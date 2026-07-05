package com.sbi.service;

import com.sbi.dto.Api60429Response;
import com.sbi.dto.Api67000Response;
import com.sbi.dto.CersaiEnquiryResponse;
import com.sbi.exception.ApiNonRetryableException;
import com.sbi.exception.ApiRetryableException;
import com.sbi.model.FolderIdentifier;

import java.nio.file.Path;

/**
 * Implement each method with the real REST call. Throw ApiRetryableException
 * for transient failures (timeout, connection reset, 5xx) so the controller
 * retries automatically; throw ApiNonRetryableException for anything that
 * should go straight to the exception folder (4xx, business rejection,
 * malformed response).
 */
public interface CustomerApiService {

    Api60429Response fetch60429(FolderIdentifier id) throws ApiRetryableException, ApiNonRetryableException;

    Api67000Response fetch67000(FolderIdentifier id) throws ApiRetryableException, ApiNonRetryableException;

    CersaiEnquiryResponse doAnEnquiry(FolderIdentifier id) throws ApiRetryableException, ApiNonRetryableException;

    /**
     * Called only when the CERSAI enquiry returned an existing ckycNumber -
     * download the authoritative documents from CERSAI into destinationFolder
     * instead of relying on whatever is physically in the branch's folder.
     */
    void downloadDocumentsFromCkyc(FolderIdentifier id, String ckycNumber, Path destinationFolder)
            throws ApiRetryableException, ApiNonRetryableException;
}
