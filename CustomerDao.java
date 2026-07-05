package com.sbi.dao;

import com.sbi.dto.Api60429Response;
import com.sbi.dto.Api67000Response;
import com.sbi.dto.CersaiEnquiryResponse;
import com.sbi.model.FolderIdentifier;

/** Implement each method with your real JDBC/DAO logic. */
public interface CustomerDao {

    /** Current status from the main table, e.g. "CP", "HOLD", "CLOSED". Return null if the CIF isn't found. */
    String getCifStatus(String cif);

    /** Secondary validation - e.g. branch code / account number matches master records. Return false to reject the folder. */
    boolean validateCustomerDetails(FolderIdentifier id);

    /** Insert/update whichever of the 4-5 tables correspond to the 60429 payload. */
    void saveBranchApiData(FolderIdentifier id, Api60429Response response);

    /** Insert/update the CBS-related tables. */
    void saveCbsApiData(FolderIdentifier id, Api67000Response response);

    /** Insert/update the CERSAI/CKYC-related tables. */
    void saveCersaiEnquiryData(FolderIdentifier id, CersaiEnquiryResponse response);

    void updateCustomerStatus(String cif, String status);

    void insertHistory(String cif, String message);
}
