package com.sbi.model;

/**
 * Parsed representation of a customer folder name: cif_branchCode_accountNumber
 * with fixed digit lengths 17_5_17. Validates strictly - any folder that
 * doesn't match goes to the exception folder rather than being guessed at.
 */
public record FolderIdentifier(String cif, String branchCode, String accountNumber, String folderName) {

    private static final int CIF_LEN = 17;
    private static final int BRANCH_LEN = 5;
    private static final int ACCOUNT_LEN = 17;

    public static FolderIdentifier parse(String folderName) {
        String[] parts = folderName.split("_");
        if (parts.length != 3) {
            throw new IllegalArgumentException(
                    "Folder name '" + folderName + "' does not match cif_branchCode_accountNumber pattern");
        }
        String cif = parts[0];
        String branchCode = parts[1];
        String accountNumber = parts[2];

        requireDigits(cif, CIF_LEN, "cif", folderName);
        requireDigits(branchCode, BRANCH_LEN, "branchCode", folderName);
        requireDigits(accountNumber, ACCOUNT_LEN, "accountNumber", folderName);

        return new FolderIdentifier(cif, branchCode, accountNumber, folderName);
    }

    private static void requireDigits(String value, int expectedLen, String fieldName, String folderName) {
        if (value.length() != expectedLen || !value.chars().allMatch(Character::isDigit)) {
            throw new IllegalArgumentException(
                    "Invalid " + fieldName + " segment ('" + value + "') in folder '" + folderName
                            + "' - expected exactly " + expectedLen + " digits");
        }
    }
}
