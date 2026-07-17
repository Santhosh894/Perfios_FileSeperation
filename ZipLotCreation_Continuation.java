// ============================================================================
// CONTINUATION LOGIC for MainController.zipCreate(...)
// Java 25 / Spring 7 / No Maven (drop zip4j + Apache POI jars into your lib path)
// NFS-storage aware: no OS file-locking assumptions, atomic renames only within
// the same mount, retry-on-transient-IOException for the classic NFS hiccups
// (stale handle / "directory not empty" right after a rename).
//
// Everything you already wrote is left exactly as-is. This file shows:
//   (A) new imports to add at the top of MainController
//   (B) new fields to add to MainController
//   (C) the missing tail of the for-loop, to paste where your
//       "//Need to continue code here" comment is
//   (D) the while-wrapper so the batch re-fetches until input is empty
//   (E) new private helper methods + the CustomerRow record
// ============================================================================


// ---------------------------------------------------------------------------
// (A) NEW IMPORTS  (add alongside your existing zip4j imports)
// ---------------------------------------------------------------------------
/*
import net.lingala.zip4j.ZipFile;
import net.lingala.zip4j.model.ZipParameters;
import net.lingala.zip4j.model.enums.EncryptionMethod;
import net.lingala.zip4j.model.enums.AesKeyStrength;
import net.lingala.zip4j.model.enums.CompressionMethod;
import net.lingala.zip4j.exception.ZipException;

import org.apache.poi.ss.usermodel.*;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;

import java.io.BufferedOutputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.locks.ReentrantLock;
*/


// ---------------------------------------------------------------------------
// (B) NEW FIELDS  (add inside MainController, near your other private fields)
// ---------------------------------------------------------------------------
/*
    // ---- lot accumulation state (per lcpc call to zipCreate) ----
    private final List<Path> currentLotCleanFolders = new ArrayList<>();
    private final List<CustomerRow> currentLotRows = new ArrayList<>();
    private final ReentrantLock lotLock = new ReentrantLock();
    private int lotSequence = 0;
*/


// ---------------------------------------------------------------------------
// (C) PASTE THIS in place of:
//     //Need to continue code here
//     ... (all the other // comment lines you had there)
// It picks up immediately after your existing:
//     boolean cifNotUnderProcess = perfiosService.checkStatusInMainTables(customer.cifNumber());
//     ...
//     if (!cifNotUnderProcess) { ... continue; }
// ---------------------------------------------------------------------------
/*
            // 1) Validate the claimed folder, then push its contents into clean/
            if (!validateCustomerFolder(claimed, customer)) {
                remarks = "VALIDATION_FAILED";
                generateResponse(false, customerFolder, customerId, customer, remarks, lcpc, "");
                moveToException(claimed, customerId, remarks);
                releaseClaim(claimed);
                continue;
            }

            Path cleanTarget = moveValidatedFolderToClean(claimed, CleanFolder.toPath());
            Logger.info("Customer folder pushed to clean location {}", cleanTarget);

            // 2) Pull full CBS/PERFIOS row for the excel (CIF, Account, DOB, Name, Address)
            CustomerRow row = buildCustomerRow(customer, perfiosDetailsDAO);

            // 3) Accumulate into the current lot; flush (zip + excel) once it's full
            lotLock.lock();
            try {
                currentLotCleanFolders.add(cleanTarget);
                currentLotRows.add(row);

                if (currentLotCleanFolders.size() >= LotCap) {
                    flushLot(lcpc, outputPath);
                }
            } finally {
                lotLock.unlock();
            }

            // 4) History + master status - method calls only, you're implementing these
            perfiosService.insertProcessingHistory(customer.cifNumber(), customerId, "CLEAN_PUSHED", hostId);
            perfiosService.updateMasterStatus(customer.cifNumber(), "PROCESSED");

            // 5) Drop the processing copy now that clean/ has it - this also removes
            //    the ".claim" marker written by writeClaimMarker(), releasing the claim.
            releaseClaim(claimed);

        } // end for (Path customerFolder : customerFolders)

        // Flush whatever partial lot is left once the batch is exhausted
        lotLock.lock();
        try {
            if (!currentLotCleanFolders.isEmpty()) {
                flushLot(lcpc, outputPath);
            }
        } finally {
            lotLock.unlock();
        }
*/


// ---------------------------------------------------------------------------
// (D) BATCH RE-FETCH WRAPPER
// Your original shape was:
//
//     List<Path> customerFolders = fetchOldestFolders(inputDir, batchSize);
//     for (Path customerFolder : customerFolders) { ... }
//
// Wrap it like this so it keeps pulling batches until input/ is empty -
// nothing inside the loop body changes, only the outer shell:
// ---------------------------------------------------------------------------
/*
        List<Path> customerFolders;
        do {
            customerFolders = fetchOldestFolders(inputDir, batchSize);

            for (Path customerFolder : customerFolders) {
                // <-- everything you already wrote (claimFolder, FolderIdentifier.parse,
                //     checkStatusInPerfiosTable, checkStatusInMainTables, and section (C)
                //     above) goes here, completely unchanged -->
            }

            lotLock.lock();
            try {
                if (!currentLotCleanFolders.isEmpty()) {
                    flushLot(lcpc, outputPath);
                }
            } finally {
                lotLock.unlock();
            }
        } while (!customerFolders.isEmpty());
*/


// ---------------------------------------------------------------------------
// (E) NEW PRIVATE HELPERS + RECORD  (add inside MainController)
// ---------------------------------------------------------------------------

/*
    private record CustomerRow(
            String cifNumber,
            String accountNumber,
            String dateOfBirth,
            String firstName,
            String middleName,
            String lastName,
            String address) {
    }

    // ---- validation -------------------------------------------------------

    private boolean validateCustomerFolder(Path claimed, Customer customer) {
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(claimed)) {
            boolean hasContent = false;
            for (Path p : stream) {
                if (Files.isRegularFile(p) && Files.size(p) > 0 && !p.getFileName().toString().equals(".claim")) {
                    hasContent = true;
                }
            }
            if (!hasContent) {
                Logger.error("No usable files found in claimed folder {}", claimed);
            }
            return hasContent;
        } catch (IOException e) {
            Logger.error("Validation failed for {}: {}", claimed, e.getMessage());
            return false;
        }
    }

    // ---- clean folder push -------------------------------------------------

    private Path moveValidatedFolderToClean(Path claimedFolder, Path cleanTargetFolder) {
        try {
            Files.createDirectories(cleanTargetFolder);
            try (DirectoryStream<Path> stream = Files.newDirectoryStream(claimedFolder)) {
                for (Path file : stream) {
                    if (file.getFileName().toString().equals(".claim")) {
                        continue; // never carry the claim marker into clean storage
                    }
                    copyForNfs(file, cleanTargetFolder.resolve(file.getFileName()));
                }
            }
            return cleanTargetFolder;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to push validated folder to clean: " + claimedFolder, e);
        }
    }

    // NFS-safe copy: write to a temp sibling, then atomically rename, retrying
    // on the transient IOExceptions NFS throws right after concurrent writes.
    private void copyForNfs(Path source, Path target) throws IOException {
        Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
        IOException last = null;
        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                Files.copy(source, tmp, StandardCopyOption.REPLACE_EXISTING);
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                return;
            } catch (IOException e) {
                last = e;
                Logger.error("NFS copy attempt {} failed for {}: {}", attempt, source, e.getMessage());
                sleepBackoff(attempt);
            }
        }
        throw last;
    }

    private void sleepBackoff(int attempt) throws IOException {
        try {
            Thread.sleep(200L * attempt);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted during NFS retry backoff", ie);
        }
    }

    // ---- excel row lookup ---------------------------------------------------

    private CustomerRow buildCustomerRow(Customer customer, PerfiosDetailsDAO dao) {
        // Expected to return the CBS row shared with PERFIOS:
        // CIF Number, Account Number, DOB, First/Middle/Last Name, Address
        var detail = dao.fetchCbsDetail(customer.cifNumber());
        return new CustomerRow(
                customer.cifNumber(),
                detail.accountNumber(),
                detail.dateOfBirth(),
                detail.firstName(),
                detail.middleName(),
                detail.lastName(),
                detail.address());
    }

    // ---- lot flush: zip of clean folders + password-protected excel ---------

    private void flushLot(String lcpc, String outputPath) {
        if (currentLotCleanFolders.isEmpty()) {
            return;
        }
        lotSequence++;
        String lotTag = lcpc + "_LOT_" + dateFormatformat.format(new Date()) + "_" + lotSequence;

        try {
            Path outDir = Paths.get(outputPath, lcpc);
            Files.createDirectories(outDir);

            // a) password-protected zip of this lot's clean customer folders
            Path lotZip = outDir.resolve(lotTag + ".zip");
            zipFoldersPasswordProtected(currentLotCleanFolders, lotZip, resolveZipPassword());
            Logger.info("Created lot zip {} with {} customers", lotZip, currentLotCleanFolders.size());

            // b) excel of the CBS rows for this same lot, then zipped separately
            Path excelFile = outDir.resolve(lotTag + ".xlsx");
            writeCustomerExcel(currentLotRows, excelFile);

            Path excelZip = outDir.resolve(lotTag + "_excel.zip");
            zipFilePasswordProtected(excelFile, excelZip, resolveZipPassword());
            Files.deleteIfExists(excelFile); // output/ should only hold the protected zip

            Logger.info("Created lot excel zip {} with {} rows", excelZip, currentLotRows.size());

            // history/status for the lot as a whole - implement separately
            perfiosService.recordLotOutput(lotTag, lotZip.toString(), excelZip.toString(), currentLotRows.size());

        } catch (IOException e) {
            Logger.error("Failed to flush lot {}: {}", lotTag, e.getMessage());
            // perfiosService.markLotFailed(lotTag, e.getMessage());
        } finally {
            currentLotCleanFolders.clear();
            currentLotRows.clear();
        }
    }

    private String resolveZipPassword() {
        return DMSProperties.getInstance().getProperty("ZIP_PASSWORD");
    }

    private void zipFoldersPasswordProtected(List<Path> folders, Path zipTarget, String password) throws IOException {
        ZipParameters params = new ZipParameters();
        params.setEncryptFiles(true);
        params.setEncryptionMethod(EncryptionMethod.AES);
        params.setAesKeyStrength(AesKeyStrength.KEY_STRENGTH_256);
        params.setCompressionMethod(CompressionMethod.DEFLATE);

        try (ZipFile zipFile = new ZipFile(zipTarget.toFile(), password.toCharArray())) {
            for (Path folder : folders) {
                zipFile.addFolder(folder.toFile(), params);
            }
        } catch (ZipException e) {
            throw new IOException("Failed to create password protected zip " + zipTarget, e);
        }
    }

    private void zipFilePasswordProtected(Path file, Path zipTarget, String password) throws IOException {
        ZipParameters params = new ZipParameters();
        params.setEncryptFiles(true);
        params.setEncryptionMethod(EncryptionMethod.AES);
        params.setAesKeyStrength(AesKeyStrength.KEY_STRENGTH_256);

        try (ZipFile zipFile = new ZipFile(zipTarget.toFile(), password.toCharArray())) {
            zipFile.addFile(file.toFile(), params);
        } catch (ZipException e) {
            throw new IOException("Failed to create password protected zip " + zipTarget, e);
        }
    }

    // ---- excel writing --------------------------------------------------------

    private void writeCustomerExcel(List<CustomerRow> rows, Path target) throws IOException {
        try (Workbook workbook = new XSSFWorkbook()) {
            Sheet sheet = workbook.createSheet("CBS_DATA");
            String[] headers = {
                    "CIF Number", "Account Number", "Date Of Birth",
                    "First Name", "Middle Name", "Last Name", "Address"
            };
            Row headerRow = sheet.createRow(0);
            for (int c = 0; c < headers.length; c++) {
                headerRow.createCell(c).setCellValue(headers[c]);
            }

            int r = 1;
            for (CustomerRow row : rows) {
                Row dataRow = sheet.createRow(r++);
                dataRow.createCell(0).setCellValue(row.cifNumber());
                dataRow.createCell(1).setCellValue(row.accountNumber());
                dataRow.createCell(2).setCellValue(row.dateOfBirth());
                dataRow.createCell(3).setCellValue(row.firstName());
                dataRow.createCell(4).setCellValue(row.middleName());
                dataRow.createCell(5).setCellValue(row.lastName());
                dataRow.createCell(6).setCellValue(row.address());
            }

            for (int c = 0; c < headers.length; c++) {
                sheet.autoSizeColumn(c);
            }

            try (OutputStream os = new BufferedOutputStream(Files.newOutputStream(target,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING))) {
                workbook.write(os);
                os.flush(); // force bytes out to NFS before the zip step reads the file back
            }
        }
    }

    // ---- claim release / cleanup -----------------------------------------------

    private void releaseClaim(Path claimedFolder) {
        try {
            deleteRecursively(claimedFolder);
            Logger.info("Released claim, removed processing copy for {}", claimedFolder);
        } catch (IOException e) {
            // Non-fatal: the clean/ copy already exists. Leaving the processing
            // folder behind risks it being re-claimed as stale - log loudly so
            // an ops alert can pick it up.
            Logger.error("Could not release claim for {}: {}", claimedFolder, e.getMessage());
        }
    }

    private void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        List<Path> ordered;
        try (var walk = Files.walk(root)) {
            ordered = walk.sorted(Comparator.reverseOrder()).toList();
        }
        for (Path p : ordered) {
            deleteWithRetry(p);
        }
    }

    // NFS occasionally reports "directory not empty" or a stale handle for a
    // brief window right after a sibling rename/delete - one short retry
    // clears the vast majority of these without masking a real failure.
    private void deleteWithRetry(Path p) throws IOException {
        IOException last = null;
        for (int attempt = 1; attempt <= 3; attempt++) {
            try {
                Files.deleteIfExists(p);
                return;
            } catch (IOException e) {
                last = e;
                sleepBackoff(attempt);
            }
        }
        throw last;
    }
*/
