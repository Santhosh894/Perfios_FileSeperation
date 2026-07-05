package com.sbi.dto;

import java.time.LocalDate;

/** Response from the 67000 API - CBS-side KYC data. Add real fields as needed. */
public class Api67000Response {
    private String cif;
    private LocalDate cbsUpdateDate;
    // ... add the remaining fields your team's API returns

    public String getCif() { return cif; }
    public void setCif(String cif) { this.cif = cif; }
    public LocalDate getCbsUpdateDate() { return cbsUpdateDate; }
    public void setCbsUpdateDate(LocalDate cbsUpdateDate) { this.cbsUpdateDate = cbsUpdateDate; }
}
