package com.sbi.lotzip.controller;

import com.sbi.lotzip.dao.CustomerMasterDao;
import com.sbi.lotzip.dao.LotDao;
import com.sbi.lotzip.dto.CustomerCsvRecord;
import com.sbi.lotzip.model.CustomerFolderRef;
import com.sbi.lotzip.service.ZipPasswordProvider;

import net.lingala.zip4j.ZipFile;
import net.lingala.zip4j.model.ZipParameters;
import net.lingala.zip4j.model.enums.AesKeyStrength;
import net.lingala.zip4j.model.enums.EncryptionMethod;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Controller;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Jar 4: claims the oldest lot that is (a) closed - jar 2 has stopped adding
 * to it - and (b) complete - every customer in it has reached a terminal
 * state in jar 3 (PROCESSED or EXCEPTION) - then builds one password
 * protected zip containing each PROCESSED customer's folder plus a CSV of
 * their master-table records, and hands it off atomically.
 *
 * NOTE: requires the zip4j library on the classpath (no maven here, so add
 * the jar manually - zip4j is dependency-free, a single jar is enough).
 */
@Controller
public class LotZipController {

    private static final Logger logger = LogManager.getLogger(LotZipController.class);

    @Autowired
    private LotDao lotDao;

    @Autowired
    private CustomerMasterDao customerMasterDao;

    @Autowired
    private ZipPasswordProvider zipPasswordProvider;

    // Source of PROCESSED customer folders - same output dir jar 3 writes to.
    @Value("${jar4.output.dir}")
    private String outputDirPath;

    // Final destination for completed lot zips.
    @Value("${jar4.zip.output.dir}")
    private String zipOutputDirPath;

    // Lot-level claim markers (one small directory per in-progress lot).
    @Value("${jar4.claims.dir}")
    private String claimsDirPath;

    // Where already-zipped customer folders get archived to, post-success (optional hygiene step).
    @Value("${jar4.archive.dir}")
    private String archiveDirPath;

    // How long jar 2 must have been silent on a lot before we consider it closed.
    @Value("${jar4.lot.idle.minutes:30}")
    private long lotIdleMinutes;

    // How many lots to attempt per run.
    @Value("${jar4.lot.batch.size:5}")
    private int lotBatchSize;

    // A claim left untouched this long means the owning server crashed mid-zip; release it for retry.
    @Value("${jar4.claim.stale.minutes:120}")
    private long claimStaleMinutes;

    private final String hostId = resolveHostId();

    private static String resolveHostId() {
        try {
            return InetAddress.getLocalHost().getHostName() + "-" + ProcessHandle.current().pid();
        } catch (Exception e) {
            return "unknown-" + ProcessHandle.current().pid();
        }
    }

    // =====================================================================
    // Entry point - called once per scheduler tick.
    // =====================================================================
    public void processLots() {
        Path claimsDir = Paths.get(claimsDirPath);
        reconcileStaleLotClaims(claimsDir);

        List<String> closedLots = lotDao.findClosedUnzippedLots(Duration.ofMinutes(lotIdleMinutes));
        if (closedLots.isEmpty()) {
            logger.info("No closed, unzipped lots ready this cycle.");
            return;
        }

        int handled = 0;
        for (String lotNumber : closedLots) {
            if (handled >= lotBatchSize) {
                break;
            }
            if (!claimLot(claimsDir, lotNumber)) {
                continue; // another server already has it
            }
            try {
                processOneLot(lotNumber);
                handled++;
            } catch (Exception e) {
                // Leave the claim in place - reconcileStaleLotClaims will release it
                // after the TTL so another server (or this one, next cycle) retries.
                logger.error("Failed to zip lot {}: {}", lotNumber, e.getMessage(), e);
            }
        }
    }

    // =====================================================================
    // Per-lot pipeline
    // =====================================================================
    private void processOneLot(String lotNumber) throws Exception {

        // Defensive re-check - findClosedUnzippedLots already filtered for this,
        // but re-verify right before doing real work in case anything changed.
        long expectedCount = lotDao.getExpectedCount(lotNumber);
        long terminalCount = lotDao.getTerminalCount(lotNumber);
        if (expectedCount == 0 || terminalCount < expectedCount) {
            logger.info("Lot {} not actually complete yet ({} of {} terminal) - skipping this cycle",
                    lotNumber, terminalCount, expectedCount);
            releaseLotClaim(lotNumber);
            return;
        }

        List<CustomerFolderRef> customers = lotDao.getProcessedCustomers(lotNumber);
        if (customers.isEmpty()) {
            // Every customer in the lot was rejected - nothing to zip, but the lot is still done.
            lotDao.markLotZipped(lotNumber, null);
            logger.warn("Lot {} had zero PROCESSED customers - closed with no zip produced", lotNumber);
            releaseLotClaim(lotNumber);
            return;
        }

        Path zipOutputDir = Paths.get(zipOutputDirPath);
        Files.createDirectories(zipOutputDir);
        // Built under a temp name IN THE SAME directory as the final zip, so the
        // final hand-off is a same-filesystem atomic rename, not a cross-fs copy.
        Path tempZip = zipOutputDir.resolve(".tmp_" + lotNumber + "_" + System.nanoTime() + ".zip");
        Path csvTempFile = Files.createTempFile("lot_" + lotNumber + "_", ".csv");

        try {
            String password = zipPasswordProvider.getPasswordForLot(lotNumber);

            ZipParameters zipParameters = new ZipParameters();
            zipParameters.setEncryptFiles(true);
            zipParameters.setEncryptionMethod(EncryptionMethod.AES);
            zipParameters.setAesKeyStrength(AesKeyStrength.KEY_STRENGTH_256);

            List<CustomerCsvRecord> csvRecords = new ArrayList<>(customers.size());

            try (ZipFile zipFile = new ZipFile(tempZip.toFile(), password.toCharArray())) {
                for (CustomerFolderRef customer : customers) {
                    Path customerFolder = Paths.get(outputDirPath, customer.folderName());
                    if (!Files.isDirectory(customerFolder)) {
                        // Something is inconsistent between DB status and the filesystem -
                        // bail out of the whole lot rather than ship a zip with a customer missing.
                        throw new IllegalStateException(
                                "Lot " + lotNumber + ": output folder missing for cif " + customer.cif()
                                        + " (" + customerFolder + ") despite status=PROCESSED");
                    }
                    zipFile.addFolder(customerFolder.toFile(), zipParameters);
                    csvRecords.add(customerMasterDao.fetchForCsv(customer.cif()));
                }

                writeCsv(csvTempFile, csvRecords);
                zipFile.addFile(csvTempFile.toFile(), zipParameters);
            }

            // Atomic hand-off - the zip only ever appears at its real name once fully written.
            // No downstream process can ever see a half-built zip.
            Path finalZip = zipOutputDir.resolve(lotNumber + "_" + Instant.now().toEpochMilli() + ".zip");
            Files.move(tempZip, finalZip, StandardCopyOption.ATOMIC_MOVE);

            // Only touch DB / mark done AFTER the zip is safely in place - keeps
            // "zip exists on disk" and "DB says zipped" from ever disagreeing.
            for (CustomerFolderRef customer : customers) {
                customerMasterDao.updateStatus(customer.cif(), "ZIPPED");
            }
            lotDao.markLotZipped(lotNumber, finalZip.getFileName().toString());

            archiveZippedCustomerFolders(lotNumber, customers);

            logger.info("Lot {} zipped: {} ({} customers)", lotNumber, finalZip, customers.size());
            releaseLotClaim(lotNumber);

        } finally {
            Files.deleteIfExists(tempZip); // no-op once successfully moved
            Files.deleteIfExists(csvTempFile);
        }
    }

    // ---------------- CSV ----------------

    private void writeCsv(Path csvFile, List<CustomerCsvRecord> records) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("CIF,BranchCode,AccountNumber,Status,ProcessedDate").append(System.lineSeparator());
        for (CustomerCsvRecord r : records) {
            sb.append(csvEscape(r.cif())).append(',')
                    .append(csvEscape(r.branchCode())).append(',')
                    .append(csvEscape(r.accountNumber())).append(',')
                    .append(csvEscape(r.status())).append(',')
                    .append(csvEscape(String.valueOf(r.processedDate())))
                    .append(System.lineSeparator());
        }
        Files.writeString(csvFile, sb.toString(), StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
    }

    private String csvEscape(String value) {
        if (value == null) {
            return "";
        }
        if (value.contains(",") || value.contains("\"") || value.contains("\n")) {
            return "\"" + value.replace("\"", "\"\"") + "\"";
        }
        return value;
    }

    // ---------------- post-success hygiene ----------------

    /**
     * Best-effort: moves each zipped customer's folder out of output/ into an
     * archive dir once the zip is safely written. Non-fatal if it fails -
     * the zip file itself (already marked in DB) is the source of truth, this
     * is purely to keep output/ from growing forever with already-shipped folders.
     */
    private void archiveZippedCustomerFolders(String lotNumber, List<CustomerFolderRef> customers) {
        Path archiveDir = Paths.get(archiveDirPath, lotNumber);
        try {
            Files.createDirectories(archiveDir);
        } catch (IOException e) {
            logger.warn("Could not create archive dir for lot {}: {}", lotNumber, e.getMessage());
            return;
        }
        for (CustomerFolderRef customer : customers) {
            Path source = Paths.get(outputDirPath, customer.folderName());
            Path target = archiveDir.resolve(customer.folderName());
            try {
                Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException e) {
                logger.warn("Could not archive {} after zipping lot {}: {}",
                        customer.folderName(), lotNumber, e.getMessage());
            }
        }
    }

    // =====================================================================
    // Lot-level claim / release / stale-reconciliation
    // =====================================================================

    private boolean claimLot(Path claimsDir, String lotNumber) {
        Path claimDir = claimsDir.resolve(lotNumber);
        try {
            Files.createDirectories(claimsDir);
            Files.createDirectory(claimDir); // atomic - fails if another server already made it
            Files.writeString(claimDir.resolve(".claim"),
                    "host=" + hostId + System.lineSeparator() + "claimedAt=" + Instant.now());
            return true;
        } catch (FileAlreadyExistsException e) {
            return false; // already claimed - expected under concurrency, not an error
        } catch (IOException e) {
            logger.error("Failed to claim lot {}: {}", lotNumber, e.getMessage(), e);
            return false;
        }
    }

    private void releaseLotClaim(String lotNumber) {
        Path claimDir = Paths.get(claimsDirPath, lotNumber);
        try {
            deleteDirectoryRecursively(claimDir);
        } catch (IOException e) {
            logger.warn("Could not release claim for lot {}: {}", lotNumber, e.getMessage());
        }
    }

    private void reconcileStaleLotClaims(Path claimsDir) {
        if (!Files.isDirectory(claimsDir)) {
            return;
        }
        long staleMillis = Duration.ofMinutes(claimStaleMinutes).toMillis();
        long now = System.currentTimeMillis();

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(claimsDir, Files::isDirectory)) {
            for (Path claimDir : stream) {
                try {
                    Path marker = claimDir.resolve(".claim");
                    long referenceTime = Files.exists(marker)
                            ? Files.getLastModifiedTime(marker).toMillis()
                            : Files.getLastModifiedTime(claimDir).toMillis();
                    if (now - referenceTime >= staleMillis) {
                        logger.warn("Releasing stale lot claim {} (idle > {} min)", claimDir.getFileName(), claimStaleMinutes);
                        deleteDirectoryRecursively(claimDir);
                    }
                } catch (IOException e) {
                    logger.warn("Could not evaluate claim {} during reconciliation: {}", claimDir, e.getMessage());
                }
            }
        } catch (IOException e) {
            logger.warn("Could not scan claims dir for reconciliation: {}", e.getMessage());
        }
    }

    private void deleteDirectoryRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        Files.walkFileTree(dir, new SimpleFileVisitor<Path>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path directory, IOException exc) throws IOException {
                Files.delete(directory);
                return FileVisitResult.CONTINUE;
            }
        });
    }
}
