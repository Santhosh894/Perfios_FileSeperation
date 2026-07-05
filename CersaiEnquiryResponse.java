package com.sbi.dto;

import java.time.LocalDate;

/** Response from the CERSAI/CKYC enquiry API. Add real fields as needed. */
public class CersaiEnquiryResponse {
    private String cif;
    private LocalDate cersaiDate;
    private String ckycNumber; // null/blank if the customer has no CKYC record yet

    public String getCif() { return cif; }
    public void setCif(String cif) { this.cif = cif; }
    public LocalDate getCersaiDate() { return cersaiDate; }
    public void setCersaiDate(LocalDate cersaiDate) { this.cersaiDate = cersaiDate; }
    public String getCkycNumber() { return ckycNumber; }
    public void setCkycNumber(String ckycNumber) { this.ckycNumber = ckycNumber; }
}
