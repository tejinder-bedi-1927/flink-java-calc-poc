package com.example.inbound.common;

import com.example.core.common.FileFormat;
import com.example.core.common.Literals;
import com.google.common.collect.Sets;
import org.apache.commons.lang3.StringUtils;

import java.util.Set;

public enum LayoutType {
    LDR(), EQRMS();

    private final String lineSeparator;
    private final String fieldSeparator;
    private final FileFormat fileFormat;
    private final Set<String> dataFileSetPattern;
    private final Boolean hasHeader;
    private final Boolean hasTrailer;
    private final String readyFilePattern;

    public String getLineSeparator() { return lineSeparator; }
    public String getFieldSeparator() { return fieldSeparator; }
    public FileFormat getFileFormat() { return fileFormat; }
    public Boolean getHasHeader() { return hasHeader; }
    public Boolean getHasTrailer() { return hasTrailer; }
    public String getReadyFilePattern() { return readyFilePattern; }
    public Set<String> getDataFileSetPattern() { return dataFileSetPattern; }

    private LayoutType() {
        this.lineSeparator = Literals.NEWLINE;
        this.fieldSeparator = Literals.SOH;
        this.fileFormat = FileFormat.GZIP;
        this.dataFileSetPattern = Sets.newHashSet("*_ind.dat", "*_bal.dat");
        this.hasHeader = Boolean.FALSE;
        this.hasTrailer = Boolean.FALSE;
        this.readyFilePattern = "_ind.trl";
    }

    public static LayoutType findByCode(String code) {
        for (LayoutType layoutType : LayoutType.values()) {
            if (StringUtils.equals(layoutType.name(), code)) {
                return layoutType;
            }
        }
        throw new RuntimeException("Invalid LayoutType code: " + code);
    }
}
