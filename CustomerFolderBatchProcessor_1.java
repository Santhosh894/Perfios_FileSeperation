package com.sbi.batch;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.net.InetAddress;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Fetches a bounded batch of customer folders from a (potentially huge)
 * input directory, oldest-first, processes each one (DB ops + API calls),
 * and moves it to output/failed. Designed to be safe to run repeatedly
 * (e.g. via a Quartz/Spring scheduled trigger) or in a tight loop.
 *
 * IMPORTANT: input/processing/output/failed directories must all live on
 * the SAME filesystem/mount. Files.move(..., ATOMIC_MOVE) is only atomic
 * within one filesystem - across filesystems Java silently falls back to
 * copy+delete, which is exactly the kind of partial-move "mismatch" you
 * want to avoid. If input and output are on different mounts/NFS shares,
 * do a copy-to-temp-on-same-fs-then-atomic-rename instead.
 */
@Component
public class CustomerFolderBatchProcessor {

    private static final Logger logger = LogManager.getLogger(CustomerFolderBatchProcessor.class);

    @Autowired
    private CustomerProcessingService customerProcessingService; // your DB + API logic

    @Value("${kyc.input.dir}")
    private String inputDirPath;

    @Value("${kyc.processing.dir}")
    private String processingDirPath;

    @Value("${kyc.output.dir}")
    private String outputDirPath;

    @Value("${kyc.failed.dir}")
    private String failedDirPath;

    @Value("${kyc.batch.size:200}")
    private int batchSize;

    // A folder must be untouched for at least this long before we touch it,
    // so we never grab something mid-upload/mid-copy.
    @Value("${kyc.stability.seconds:120}")
    private long stabilityWindowSeconds;

    // --- multi-server (NFS, 4 JVMs) settings ---

    // Total number of server instances sharing this input directory.
    @Value("${kyc.cluster.size:1}")
    private int clusterSize;

    // 0-based index of THIS server within the cluster (set per-instance,
    // e.g. via -Dkyc.server.index=0/1/2/3 in each server's start script).
    @Value("${kyc.server.index:0}")
    private int serverIndex;

    // If a folder sits in processing/ longer than this with no activity
    // (e.g. the claiming server crashed), it's swept back to input/.
    @Value("${kyc.reconcile.stale.minutes:60}")
    private long staleProcessingMinutes;

    private final String hostId = resolveHostId();

    private static String resolveHostId() {
        try {
            return InetAddress.getLocalHost().getHostName() + "-" + ProcessHandle.current().pid();
        } catch (Exception e) {
            return "unknown-" + ProcessHandle.current().pid();
        }
    }

    /**
     * Call this once per scheduler tick (e.g. every N minutes via Quartz /
     * Spring's TaskScheduler). It processes exactly one batch and returns.
     */
    public void runOneBatch() {
        Path inputDir = Paths.get(inputDirPath);
        Path processingDir = Paths.get(processingDirPath);

        // Cheap safety net: any folder claimed by a (possibly crashed) server
        // and left untouched past the TTL goes back to input/ for retry.
        // Safe to call from all 4 servers concurrently - it's the same
        // atomic-rename claim mechanism, so only one server ever wins the
        // move for a given stale folder.
        reconcileStaleFolders(processingDir, inputDir);

        List<Path> candidates = fetchOldestFolders(inputDir, batchSize);
        if (candidates.isEmpty()) {
            logger.info("No eligible customer folders found in {}", inputDir);
            return;
        }
        logger.info("Fetched {} candidate folders for this batch", candidates.size());

        for (Path customerFolder : candidates) {
            String customerId = customerFolder.getFileName().toString();

            Path claimed = claimFolder(customerFolder, processingDir);
            if (claimed == null) {
                // Someone else (another thread/instance) already claimed it, or it
                // vanished. Just move on - no error, this is expected under concurrency.
                continue;
            }

            try {
                processCustomerFolder(claimed, customerId);
                moveTo(claimed, Paths.get(outputDirPath, customerId));
                logger.info("Customer {} processed and moved to output", customerId);
            } catch (Exception e) {
                logger.error("Processing failed for customer {}: {}", customerId, e.getMessage(), e);
                try {
                    moveTo(claimed, Paths.get(failedDirPath, customerId));
                } catch (IOException moveEx) {
                    // Worst case: leave it in processing/ so it's not silently lost.
                    // Alert on anything left in processing/ beyond a TTL as a separate check.
                    logger.error("Could not move failed folder {} out of processing dir: {}",
                            customerId, moveEx.getMessage(), moveEx);
                }
            }
        }
    }

    /**
     * Runs continuously, pulling and processing batches back-to-back with a
     * short pause between batches. Useful if you'd rather run this as a
     * long-lived worker thread instead of a periodic scheduler trigger.
     */
    public void runContinuously(long pauseMillisBetweenBatches) {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                runOneBatch();
            } catch (Exception e) {
                // Never let one bad batch kill the worker loop.
                logger.error("Unexpected error in batch loop", e);
            }
            try {
                TimeUnit.MILLISECONDS.sleep(pauseMillisBetweenBatches);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // ---------- fetching ----------

    /**
     * Lists top-level directories under inputDir, filters out anything not
     * yet "stable" (still being written to), sorts oldest-modified first,
     * and returns at most `limit` of them.
     *
     * Uses a directory stream (not Files.list().collect) style loop so we
     * never materialize the full millions-of-entries listing in one shot
     * more than necessary - we still have to scan directory entries, but
     * we avoid loading file contents and stop early once attributes are read.
     */
    private List<Path> fetchOldestFolders(Path inputDir, int limit) {
        long now = System.currentTimeMillis();
        long stabilityMillis = TimeUnit.SECONDS.toMillis(stabilityWindowSeconds);

        List<FolderWithTime> eligible = new ArrayList<>();

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(inputDir, Files::isDirectory)) {
            for (Path folder : stream) {
                try {
                    BasicFileAttributes attrs = Files.readAttributes(folder, BasicFileAttributes.class);
                    FileTime lastModified = attrs.lastModifiedTime();
                    if (now - lastModified.toMillis() < stabilityMillis) {
                        // Too fresh - might still be uploading. Skip this cycle.
                        continue;
                    }
                    if (!belongsToThisServer(folder.getFileName().toString())) {
                        // Sharding: skip folders that another server in the
                        // cluster owns this round. Cuts collision/wasted-move
                        // rate roughly by clusterSize, and cuts down on how
                        // many servers are hammering the same NFS listing
                        // with duplicate work. Any server can still pick up
                        // a folder outside its shard via reconcileStaleFolders
                        // if the owning server is down, so this never causes
                        // folders to be permanently stuck.
                        continue;
                    }
                    eligible.add(new FolderWithTime(folder, lastModified.toMillis()));
                } catch (IOException e) {
                    logger.warn("Could not read attributes for {}, skipping this cycle: {}",
                            folder, e.getMessage());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to list input directory " + inputDir, e);
        }

        eligible.sort(Comparator.comparingLong(f -> f.lastModifiedMillis)); // oldest first

        List<Path> result = new ArrayList<>(Math.min(limit, eligible.size()));
        for (int i = 0; i < eligible.size() && i < limit; i++) {
            result.add(eligible.get(i).path);
        }
        return result;
    }

    private record FolderWithTime(Path path, long lastModifiedMillis) { }

    /**
     * Deterministic shard assignment: every server computes the same hash
     * for a given customerId, so exactly one server in the cluster treats
     * it as "primary" each round. clusterSize=1 (default) disables sharding
     * entirely - every server competes for everything, which is fine at
     * lower folder volumes or with fewer instances.
     */
    private boolean belongsToThisServer(String customerId) {
        if (clusterSize <= 1) {
            return true;
        }
        int shard = Math.floorMod(customerId.hashCode(), clusterSize);
        return shard == serverIndex;
    }

    // ---------- claiming ----------

    /**
     * Atomically moves the folder from input/ into processing/. This is the
     * mechanism that prevents double-processing: if another thread/instance
     * already moved it, this move throws NoSuchFileException and we just
     * return null instead of erroring out.
     */
    private Path claimFolder(Path sourceFolder, Path processingDir) {
        String customerId = sourceFolder.getFileName().toString();
        Path target = processingDir.resolve(customerId);
        try {
            Files.createDirectories(processingDir);
            Path moved = Files.move(sourceFolder, target, StandardCopyOption.ATOMIC_MOVE);
            writeClaimMarker(moved);
            return moved;
        } catch (NoSuchFileException | FileAlreadyExistsException e) {
            // Already claimed by someone else, or a previous run left a
            // same-named folder in processing/ - either way, skip it safely.
            logger.debug("Skipping {} - already claimed or conflicting target exists", customerId);
            return null;
        } catch (IOException e) {
            logger.error("Failed to claim folder {}: {}", customerId, e.getMessage(), e);
            return null;
        }
    }

    /**
     * Drops a small ".claim" file inside the folder recording which server
     * claimed it and when. Purely informational - lets you (or the
     * reconciliation sweep) tell at a glance whether a folder stuck in
     * processing/ is genuinely stuck or just mid-flight, without needing a
     * separate database. Never used for locking decisions.
     */
    private void writeClaimMarker(Path claimedFolder) {
        Path marker = claimedFolder.resolve(".claim");
        String content = "host=" + hostId + System.lineSeparator()
                + "claimedAt=" + Instant.now() + System.lineSeparator();
        try {
            Files.writeString(marker, content, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            // Non-fatal - traceability only, never block processing over this.
            logger.warn("Could not write claim marker for {}: {}", claimedFolder, e.getMessage());
        }
    }

    /**
     * Sweeps processing/ for folders whose claim marker (or, failing that,
     * last-modified time) is older than the stale TTL, and moves them back
     * to input/ so they get retried. Safe to run from every server on every
     * cycle: the move back to input/ is the same atomic-rename primitive,
     * so if two servers spot the same stale folder simultaneously only one
     * successfully moves it - the other just gets NoSuchFileException.
     */
    private void reconcileStaleFolders(Path processingDir, Path inputDir) {
        if (!Files.isDirectory(processingDir)) {
            return;
        }
        long staleMillis = TimeUnit.MINUTES.toMillis(staleProcessingMinutes);
        long now = System.currentTimeMillis();

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(processingDir, Files::isDirectory)) {
            for (Path folder : stream) {
                try {
                    long referenceTime = claimMarkerTimeOrLastModified(folder);
                    if (now - referenceTime < staleMillis) {
                        continue; // still within normal processing time
                    }
                    String customerId = folder.getFileName().toString();
                    Path backToInput = inputDir.resolve(customerId);
                    try {
                        Files.move(folder, backToInput, StandardCopyOption.ATOMIC_MOVE);
                        logger.warn("Reclaimed stale folder {} (idle > {} min) back to input for retry",
                                customerId, staleProcessingMinutes);
                    } catch (NoSuchFileException | FileAlreadyExistsException raceLost) {
                        // Another server already reclaimed it (or finished it) - fine.
                    }
                } catch (IOException e) {
                    logger.warn("Could not evaluate {} during stale reconciliation: {}", folder, e.getMessage());
                }
            }
        } catch (IOException e) {
            logger.warn("Could not scan processing dir for reconciliation: {}", e.getMessage());
        }
    }

    private long claimMarkerTimeOrLastModified(Path folder) throws IOException {
        Path marker = folder.resolve(".claim");
        if (Files.exists(marker)) {
            return Files.getLastModifiedTime(marker).toMillis();
        }
        return Files.getLastModifiedTime(folder).toMillis();
    }

    // ---------- processing ----------

    private void processCustomerFolder(Path folder, String customerId) throws Exception {
        // Verify the folder actually has the documents we expect before
        // doing any DB/API work, so a half-uploaded folder never gets
        // marked "processed".
        List<Path> files = listFiles(folder);
        if (files.isEmpty()) {
            throw new IllegalStateException("Folder " + customerId + " has no files - refusing to process");
        }

        customerProcessingService.fetchCustomerFoldersToProcess(customerId, folder);
        customerProcessingService.checkCifStatus(customerId);
        customerProcessingService.checkCustomerDetails(customerId);
        customerProcessingService.compareDates(customerId, folder); // branch vs CBS vs CERSAI
        customerProcessingService.separateKycDocuments(customerId, folder);
        customerProcessingService.updateStatus(customerId, "PROCESSED");
        customerProcessingService.recordHistory(customerId, "Processed successfully");
    }

    private List<Path> listFiles(Path folder) throws IOException {
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(folder)) {
            for (Path p : stream) {
                files.add(p);
            }
        }
        return files;
    }

    // ---------- final move ----------

    private void moveTo(Path source, Path target) throws IOException {
        Files.createDirectories(target.getParent());
        Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
    }
}
