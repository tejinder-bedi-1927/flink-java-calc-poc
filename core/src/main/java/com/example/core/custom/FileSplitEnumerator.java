package com.example.core.custom;

import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.enumerate.FileEnumerator;
import org.apache.flink.core.fs.FileStatus;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

public class FileSplitEnumerator implements FileEnumerator {

    private final long fileSplitSize;
    private final long minSplitSize;
    private final long maxSplitSize;

    public FileSplitEnumerator(long fileSplitSize, long minSplitSize, long maxSplitSize) {
        this.fileSplitSize = fileSplitSize;
        this.minSplitSize = minSplitSize;
        this.maxSplitSize = maxSplitSize;
    }

    @Override
    public Collection<FileSourceSplit> enumerateSplits(Path[] paths, int minDesiredSplits) throws IOException {
        List<FileSourceSplit> splits = new ArrayList<>();
        for (Path path : paths) {
            FileSystem fs = path.getFileSystem();
            FileStatus fileStatus = fs.getFileStatus(path);
            if (fileStatus.isDir()) {
                System.out.println("Enumerating directory: " + path);
                FileStatus[] files = fs.listStatus(path);
                for (FileStatus file : files) {
                    if (!file.isDir()) {
                        splits.addAll(createSplitsForFile(file));
                    }
                }
            } else {
                splits.addAll(createSplitsForFile(fileStatus));
            }
        }
        return splits;
    }

    private List<FileSourceSplit> createSplitsForFile(FileStatus file) {

        List<FileSourceSplit> splits = new ArrayList<>();
        Path filePath = file.getPath();
        long fileSize = file.getLen();
        String fileName = filePath.getName();

        if (fileSize <= 0) {
            System.out.println("Skipping empty file: " + fileName);
        }

        if (isSplittable(fileName)) {
            long splitSize = calculateOptimalSplitSize(fileSize);
            long numSplits = Math.max(1, (fileSize + splitSize - 1) / splitSize);
            for (int i = 0; i < numSplits; i++) {
                long start = i * splitSize;
                long length = Math.min(splitSize, fileSize - start);

                splits.add(new FileSourceSplit(generateSplitId(filePath, i), filePath, start, length, new String[0]));
            }
            System.out.printf(" [SPLITTABLE] %s: %d splits, size = %d MB, split size = %d MB%n", fileName, numSplits, fileSize / (1024 * 1024), splitSize / (1024 * 1024));
        } else {
            splits.add(new FileSourceSplit(generateSplitId(filePath, 0), filePath, 0, fileSize, new String[0]));
            System.out.printf(" [NON-SPLITTABLE] %s: 1 split, size = %d MB%n", fileName, fileSize / (1024 * 1024));
        }
        return splits;
    }

    private String generateSplitId(Path path, int splitNum) {
        return path.toString() + "_split_" + splitNum;
    }

    private long calculateOptimalSplitSize(long fileSize) {
        if (fileSize <= minSplitSize) {
            return fileSize;
        }
        if (fileSize >= maxSplitSize * 10) {
            return maxSplitSize;
        }
        return fileSplitSize;
    }

    private boolean isSplittable(String fileName) {
        String lowerCaseFileName = fileName.toLowerCase();
        return !lowerCaseFileName.endsWith(".gz") && !lowerCaseFileName.endsWith(".gzip");
    }

    public static Builder builder() {
        return new Builder();
    }

    private static class FileEnumeratorProvider implements FileEnumerator.Provider {
        private final long fileSplitSize;
        private final long minSplitSize;
        private final long maxSplitSize;

        public FileEnumeratorProvider(long fileSplitSize, long minSplitSize, long maxSplitSize) {
            this.fileSplitSize = fileSplitSize;
            this.minSplitSize = minSplitSize;
            this.maxSplitSize = maxSplitSize;
        }

        @Override
        public FileEnumerator create() {
            return new FileSplitEnumerator(fileSplitSize, minSplitSize, maxSplitSize);
        }
    }

    public static class Builder {
        private long fileSplitSize = 64 * 1024 * 1024;
        private long minSplitSize = 16 * 1024 * 1024;
        private long maxSplitSize = 256 * 1024 * 1024;

        public Builder fileSplitSizeInMb(long megaBytes) {
            this.fileSplitSize = megaBytes * 1024 * 1024;
            return this;
        }

        public Builder minSplitSizeInMb(long megaBytes) {
            this.minSplitSize = megaBytes * 1024 * 1024;
            return this;
        }

        public Builder maxSplitSizeInMb(long megaBytes) {
            this.maxSplitSize = megaBytes * 1024 * 1024;
            return this;
        }

        public FileEnumerator.Provider build() {
            return new FileEnumeratorProvider(fileSplitSize, minSplitSize, maxSplitSize);
        }
    }
}
