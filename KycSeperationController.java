package com.sbi.controller;

import com.sbi.dao.CustomerDao;
import com.sbi.dto.Api60429Response;
import com.sbi.dto.Api67000Response;
import com.sbi.dto.CersaiEnquiryResponse;
import com.sbi.exception.ApiNonRetryableException;
import com.sbi.exception.ApiRetryableException;
import com.sbi.exception.RetriesExhaustedException;
import com.sbi.model.FolderIdentifier;
import com.sbi.service.CustomerApiService;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Controller;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

@Controller
public class KycSeperationController {

    private static final Logger logger = LogManager.getLogger(KycSeperationController.class);

    @Autowired
    private CustomerApiService customerApiService; // you implement - 3 REST calls + CKYC download

    @Autowired
    private CustomerDao customerDao; // you implement - all DB reads/writes

    // ---- paths (wire via your existing properties/@Value setup) ----
    @Value("${kyc.input.dir}")
    private String inputDirPath;
    @Value("${kyc.processing.dir}")
    private String processingDirPath;
    @Value("${kyc.output.dir}")
    private String outputDirPath;
    @Value("${kyc.exception.dir}")
    private String exceptionDirPath;
    @Value("${kyc.kycpoa.dir}")
    private String kycPoaExtractDirPath;
    @Value("${kyc.response.dir}")
    private String responseFileDirPath;

    // ---- batching / timing ----
    @Value("${kyc.batch.size:200}")
    private int batchSize;
    @Value("${kyc.stability.seconds:120}")
    private long stabilityWindowSeconds;
    @Value("${kyc.reconcile.stale.minutes:60}")
    private long staleProcessingMinutes;

    // ---- multi-server sharding (4 servers on shared NFS) ----
    @Value("${kyc.cluster.size:1}")
    private int clusterSize;
    @Value("${kyc.server.index:0}")
    private int serverIndex;

    // ---- API retry policy ----
    @Value("${kyc.api.max.retries:3}")
    private int maxApiRetries;
    @Value("${kyc.api.retry.backoff.millis:2000}")
    private long retryBackoffMillis;

    private static final String REQUIRED_STATUS = "CP";
    // Adjust to your real naming convention for the 2 extracted documents.
    private static final String KYC_DOC_KEYWORD = "KYC";
    private static final String POA_DOC_KEYWORD = "POA";

    private final String hostId = resolveHostId();

    private static String resolveHostId() {
        try {
            return InetAddress.getLocalHost().getHostName() + "-" + ProcessHandle.current().pid();
        } catch (Exception e) {
            return "unknown-" + ProcessHandle.current().pid();
        }
    }

    // =====================================================================
    // Entry point - called once per scheduler tick from your main/App code.
    // =====================================================================
    public void seperateDocuments() {
        Path inputDir = Paths.get(inputDirPath);
        Path processingDir = Paths.get(processingDirPath);

        reconcileStaleFolders(processingDir, inputDir);

        List<Path> candidates = fetchCustomerFoldersToProcess(inputDir, batchSize);
        if (candidates.isEmpty()) {
            logger.info("No customer folders available to process in {}", inputDir);
            return;
        }
        logger.info("Fetched {} candidate folders for this run", candidates.size());

        for (Path inputFolder : candidates) {
            Path claimed = claimFolder(inputFolder, processingDir);
            if (claimed == null) {
                continue; // lost the claim race to another server/thread - expected, not an error
            }
            String rawFolderName = claimed.getFileName().toString();
            try {
                processOneCustomer(claimed, rawFolderName);
            } catch (Exception e) {
                logger.error("Unhandled error processing {}: {}", rawFolderName, e.getMessage(), e);
                moveToException(claimed, rawFolderName, "UNHANDLED_ERROR: " + e.getMessage());
            }
        }
    }

    // =====================================================================
    // Per-customer pipeline
    // =====================================================================
    private void processOneCustomer(Path claimedFolder, String rawFolderName) throws IOException {

        // Step 1: parse cif_branchCode_accountNumber (17_5_17 digits)
        FolderIdentifier id;
        try {
            id = FolderIdentifier.parse(rawFolderName);
        } catch (IllegalArgumentException badName) {
            moveToException(claimedFolder, rawFolderName, "INVALID_FOLDER_NAME: " + badName.getMessage());
            return;
        }

        // Step 2: must be CP in the main table, else -> exception folder
        if (!checkCifStatus(id, claimedFolder)) {
            return;
        }

        // Step 2b: extra master-data validation, if you need it
        if (!checkCustomerDetails(id, claimedFolder)) {
            return;
        }

        // Step 3: three APIs, each persisted right after it succeeds, each retried independently
        Api60429Response branchData;
        Api67000Response cbsData;
        CersaiEnquiryResponse cersaiData;
        try {
            branchData = fetch60429(id);
            customerDao.saveBranchApiData(id, branchData);

            cbsData = fetch67000(id);
            customerDao.saveCbsApiData(id, cbsData);

            cersaiData = doAnEnquiry(id);
            customerDao.saveCersaiEnquiryData(id, cersaiData);
        } catch (ApiNonRetryableException | RetriesExhaustedException apiFailure) {
            moveToException(claimedFolder, rawFolderName, "API_FAILURE: " + apiFailure.getMessage());
            customerDao.insertHistory(id.cif(), "Moved to exception - API failure: " + apiFailure.getMessage());
            return;
        }

        // Step 4: latest of the 3 dates
        LocalDate latestDate = compareDatesOfBranchCbsCersai(branchData, cbsData, cersaiData);

        // Step 5: ckyc number decides the document download flow
        try {
            decideDownloadFlow(id, cersaiData, claimedFolder);
        } catch (ApiRetryableException | ApiNonRetryableException ckycFailure) {
            moveToException(claimedFolder, rawFolderName, "CKYC_DOWNLOAD_FAILURE: " + ckycFailure.getMessage());
            customerDao.insertHistory(id.cif(), "Moved to exception - CKYC download failure: " + ckycFailure.getMessage());
            return;
        }

        // Step 6: pull KYC/POA docs into their own destination, same folder name preserved
        seperateKycDocuments(id, claimedFolder);

        // Step 7: move the whole customer folder (all documents) to output
        Path finalFolder = moveRemainingToDestination(claimedFolder, id);

        // Step 8: status update, response file, history
        updateTheRespectiveStatus(id, "PROCESSED");
        generateResponseFile(id, finalFolder, latestDate);
        maintainHistory(id, "Processed successfully, latestDate=" + latestDate);
    }

    // ---------------- Step 2: status check ----------------

    private boolean checkCifStatus(FolderIdentifier id, Path claimedFolder) {
        String status = customerDao.getCifStatus(id.cif());
        if (!REQUIRED_STATUS.equals(status)) {
            moveToException(claimedFolder, claimedFolder.getFileName().toString(),
                    "STATUS_NOT_CP: current status=" + status);
            customerDao.insertHistory(id.cif(), "Moved to exception - status was " + status + ", expected CP");
            return false;
        }
        return true;
    }

    private boolean checkCustomerDetails(FolderIdentifier id, Path claimedFolder) {
        if (!customerDao.validateCustomerDetails(id)) {
            moveToException(claimedFolder, claimedFolder.getFileName().toString(), "CUSTOMER_DETAILS_MISMATCH");
            customerDao.insertHistory(id.cif(), "Moved to exception - customer details mismatch");
            return false;
        }
        return true;
    }

    // ---------------- Step 3: APIs with retry ----------------

    private Api60429Response fetch60429(FolderIdentifier id) throws ApiNonRetryableException, RetriesExhaustedException {
        return callWithRetry(() -> customerApiService.fetch60429(id), "60429");
    }

    private Api67000Response fetch67000(FolderIdentifier id) throws ApiNonRetryableException, RetriesExhaustedException {
        return callWithRetry(() -> customerApiService.fetch67000(id), "67000");
    }

    private CersaiEnquiryResponse doAnEnquiry(FolderIdentifier id) throws ApiNonRetryableException, RetriesExhaustedException {
        return callWithRetry(() -> customerApiService.doAnEnquiry(id), "CERSAI_ENQUIRY");
    }

    @FunctionalInterface
    private interface ApiCall<T> {
        T call() throws ApiRetryableException, ApiNonRetryableException;
    }

    private <T> T callWithRetry(ApiCall<T> call, String apiName) throws ApiNonRetryableException, RetriesExhaustedException {
        int attempt = 0;
        while (true) {
            attempt++;
            try {
                return call.call();
            } catch (ApiNonRetryableException nonRetryable) {
                throw nonRetryable; // no point retrying a business rejection
            } catch (ApiRetryableException retryable) {
                if (attempt >= maxApiRetries) {
                    throw new RetriesExhaustedException(
                            apiName + " failed after " + attempt + " attempts: " + retryable.getMessage());
                }
                logger.warn("{} attempt {} failed, retrying: {}", apiName, attempt, retryable.getMessage());
                sleepQuietly(retryBackoffMillis * attempt); // simple linear backoff
            }
        }
    }

    private void sleepQuietly(long millis) {
        try {
            TimeUnit.MILLISECONDS.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ---------------- Step 4: date comparison ----------------

    private LocalDate compareDatesOfBranchCbsCersai(Api60429Response branchData, Api67000Response cbsData,
                                                     CersaiEnquiryResponse cersaiData) {
        // Adjust this rule to your real business logic if "latest" isn't simply max().
        return Stream.of(branchData.getBranchUpdateDate(), cbsData.getCbsUpdateDate(), cersaiData.getCersaiDate())
                .filter(Objects::nonNull)
                .max(LocalDate::compareTo)
                .orElse(null);
    }

    // ---------------- Step 5: ckyc-driven download flow ----------------

    private void decideDownloadFlow(FolderIdentifier id, CersaiEnquiryResponse cersaiData, Path claimedFolder)
            throws ApiRetryableException, ApiNonRetryableException {
        String ckycNumber = cersaiData.getCkycNumber();
        if (ckycNumber != null && !ckycNumber.isBlank()) {
            // Customer already has a CKYC record - pull the authoritative copy from CERSAI.
            customerApiService.downloadDocumentsFromCkyc(id, ckycNumber, claimedFolder);
        }
        // else: no CKYC number yet - the documents already in claimedFolder are used as-is.
    }

    // ---------------- Step 6: separate KYC/POA docs ----------------

    private void seperateKycDocuments(FolderIdentifier id, Path claimedFolder) throws IOException {
        Path destFolder = Paths.get(kycPoaExtractDirPath, id.folderName());
        Files.createDirectories(destFolder);

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(claimedFolder)) {
            for (Path file : stream) {
                if (!Files.isRegularFile(file)) {
                    continue;
                }
                String upperName = file.getFileName().toString().toUpperCase();
                if (upperName.contains(KYC_DOC_KEYWORD) || upperName.contains(POA_DOC_KEYWORD)) {
                    // Copy (not move) - the originals still need to travel to output in step 7.
                    Files.copy(file, destFolder.resolve(file.getFileName()), StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
    }

    // ---------------- Step 7: move remaining/whole folder to output ----------------

    private Path moveRemainingToDestination(Path claimedFolder, FolderIdentifier id) throws IOException {
        Path target = Paths.get(outputDirPath, id.folderName());
        Files.createDirectories(target.getParent());
        return Files.move(claimedFolder, target, StandardCopyOption.ATOMIC_MOVE);
    }

    // ---------------- Step 8: status, response file, history ----------------

    private void updateTheRespectiveStatus(FolderIdentifier id, String status) {
        customerDao.updateCustomerStatus(id.cif(), status);
    }

    private void generateResponseFile(FolderIdentifier id, Path finalFolder, LocalDate latestDate) throws IOException {
        Path responseFile = Paths.get(responseFileDirPath, id.folderName() + "_response.txt");
        Files.createDirectories(responseFile.getParent());
        String content = "CIF=" + id.cif() + System.lineSeparator()
                + "BranchCode=" + id.branchCode() + System.lineSeparator()
                + "AccountNumber=" + id.accountNumber() + System.lineSeparator()
                + "Status=PROCESSED" + System.lineSeparator()
                + "LatestDate=" + latestDate + System.lineSeparator()
                + "OutputPath=" + finalFolder + System.lineSeparator()
                + "ProcessedAt=" + Instant.now() + System.lineSeparator();
        Files.writeString(responseFile, content, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
    }

    private void maintainHistory(FolderIdentifier id, String message) {
        customerDao.insertHistory(id.cif(), message);
    }

    // ---------------- exception handling ----------------

    private void moveToException(Path claimedFolder, String folderName, String reason) {
        try {
            Path target = Paths.get(exceptionDirPath, folderName);
            Files.createDirectories(target.getParent());
            Files.move(claimedFolder, target, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            logger.error("Could not move {} to exception folder: {}", folderName, e.getMessage(), e);
        }
        logger.warn("Folder {} moved to exception: {}", folderName, reason);
    }

    // =====================================================================
    // Fetch / claim / reconcile - oldest-first, atomic-move based, NFS-safe,
    // sharded across the 4-server cluster. See earlier discussion for why
    // each of these exists.
    // =====================================================================

    private List<Path> fetchCustomerFoldersToProcess(Path inputDir, int limit) {
        long now = System.currentTimeMillis();
        long stabilityMillis = TimeUnit.SECONDS.toMillis(stabilityWindowSeconds);
        List<FolderWithTime> eligible = new ArrayList<>();

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(inputDir, Files::isDirectory)) {
            for (Path folder : stream) {
                try {
                    BasicFileAttributes attrs = Files.readAttributes(folder, BasicFileAttributes.class);
                    FileTime lastModified = attrs.lastModifiedTime();
                    if (now - lastModified.toMillis() < stabilityMillis) {
                        continue; // might still be uploading
                    }
                    if (!belongsToThisServer(folder.getFileName().toString())) {
                        continue; // another server's shard this round
                    }
                    eligible.add(new FolderWithTime(folder, lastModified.toMillis()));
                } catch (IOException e) {
                    logger.warn("Could not read attributes for {}, skipping this cycle: {}", folder, e.getMessage());
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to list input directory " + inputDir, e);
        }

        eligible.sort(Comparator.comparingLong(f -> f.lastModifiedMillis));

        List<Path> result = new ArrayList<>(Math.min(limit, eligible.size()));
        for (int i = 0; i < eligible.size() && i < limit; i++) {
            result.add(eligible.get(i).path);
        }
        return result;
    }

    private record FolderWithTime(Path path, long lastModifiedMillis) { }

    private boolean belongsToThisServer(String folderName) {
        if (clusterSize <= 1) {
            return true;
        }
        int shard = Math.floorMod(folderName.hashCode(), clusterSize);
        return shard == serverIndex;
    }

    private Path claimFolder(Path sourceFolder, Path processingDir) {
        String folderName = sourceFolder.getFileName().toString();
        Path target = processingDir.resolve(folderName);
        try {
            Files.createDirectories(processingDir);
            Path moved = Files.move(sourceFolder, target, StandardCopyOption.ATOMIC_MOVE);
            writeClaimMarker(moved);
            return moved;
        } catch (NoSuchFileException | FileAlreadyExistsException e) {
            logger.debug("Skipping {} - already claimed or conflicting target exists", folderName);
            return null;
        } catch (IOException e) {
            logger.error("Failed to claim folder {}: {}", folderName, e.getMessage(), e);
            return null;
        }
    }

    private void writeClaimMarker(Path claimedFolder) {
        Path marker = claimedFolder.resolve(".claim");
        String content = "host=" + hostId + System.lineSeparator()
                + "claimedAt=" + Instant.now() + System.lineSeparator();
        try {
            Files.writeString(marker, content, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            logger.warn("Could not write claim marker for {}: {}", claimedFolder, e.getMessage());
        }
    }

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
                        continue;
                    }
                    String folderName = folder.getFileName().toString();
                    Path backToInput = inputDir.resolve(folderName);
                    try {
                        Files.move(folder, backToInput, StandardCopyOption.ATOMIC_MOVE);
                        logger.warn("Reclaimed stale folder {} (idle > {} min) back to input for retry",
                                folderName, staleProcessingMinutes);
                    } catch (NoSuchFileException | FileAlreadyExistsException raceLost) {
                        // Another server already reclaimed/finished it - fine.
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
}
