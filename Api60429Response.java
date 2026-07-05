package com.sbi.dto;

import java.time.LocalDate;

/** Response from the 60429 API - branch-side KYC data. Add real fields as needed. */
public class Api60429Response {
    private String cif;
    private LocalDate branchUpdateDate;
    // ... add the remaining fields your team's API returns

    public String getCif() { return cif; }
    public void setCif(String cif) { this.cif = cif; }
    public LocalDate getBranchUpdateDate() { return branchUpdateDate; }
    public void setBranchUpdateDate(LocalDate branchUpdateDate) { this.branchUpdateDate = branchUpdateDate; }
}
