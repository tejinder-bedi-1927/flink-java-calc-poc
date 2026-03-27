package com.example.core.custom;

import com.example.core.model.RecordWithSource;
import lombok.Getter;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.connector.file.src.util.RecordAndPosition;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.Path;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.Serial;
import java.io.Serializable;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.GZIPInputStream;

@Getter
public class GzipLineBulkFormat implements BulkFormat<RecordWithSource<String>, FileSourceSplit>, Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private final String charsetName;
    private final byte[] delimiter;
    private final boolean skipEmptyLines;
    private final int numberHeaderLinesToSkip;
    private final int bufferSize;
    private final int batchSize;
    private final int lineLengthLimit;

    public GzipLineBulkFormat(String charsetName, byte[] delimiter, boolean skipEmptyLines, int numberHeaderLinesToSkip, int bufferSize, int batchSize, int lineLengthLimit) {
        this.charsetName = charsetName;
        this.delimiter = delimiter;
        this.skipEmptyLines = skipEmptyLines;
        this.numberHeaderLinesToSkip = numberHeaderLinesToSkip;
        this.bufferSize = bufferSize;
        this.batchSize = batchSize;
        this.lineLengthLimit = lineLengthLimit;
    }

    private Charset getCharset() {
        return Charset.forName(this.charsetName);
    }

    @Override
    public Reader<RecordWithSource<String>> restoreReader(Configuration configuration, FileSourceSplit fileSourceSplit) throws IOException {
        return null;
    }

    @Override
    public boolean isSplittable() {
        return false;
    }

    @Override
    public TypeInformation<RecordWithSource<String>> getProducedType() {
        return null;
    }

    @Override
    public BulkFormat.Reader<RecordWithSource<String>> createReader(Configuration config, FileSourceSplit split) throws IOException {
        return new GzipDelimitedReader(
                split, getCharset(), delimiter, skipEmptyLines, numberHeaderLinesToSkip, bufferSize, batchSize, lineLengthLimit);


    }

    public static class GzipDelimitedReader implements BulkFormat.Reader<RecordWithSource<String>> {

        private final FileSourceSplit split;
        private final Path filePath;
        private final GZIPInputStream gzipStream;
        private final Charset charset;
        private byte[] delimiter;
        private final boolean skipEmptyLines;
        private final int numHeaderLinesToSkip;
        private final int batchSize;
        private final int lineLengthLimit;

        private byte[] readBuffer;
        private byte[] wrapBuffer;
        private int readPos;
        private int limit;

        private byte[] surrBuffer;
        private int currOffset;
        private int currLen;

        private boolean end;
        private long currentLineNumber = 0;
        private boolean initialized = false;

        private void setResult(byte[] buffer, int offset, int len) {
            this.surrBuffer = buffer;
            this.currOffset = offset;
            this.currLen = len;
        }


        public GzipDelimitedReader(FileSourceSplit split, Charset charset, byte[] delimiter, boolean skipEmptyLines, int numberHeaderLinesToSkip, int bufferSize, int batchSize, int lineLengthLimit) throws IOException {
            this.split = split;
            this.filePath = split.path();
            this.charset = charset;
            this.delimiter = delimiter;
            this.skipEmptyLines = skipEmptyLines;
            this.numHeaderLinesToSkip = numberHeaderLinesToSkip;
            this.batchSize = batchSize;
            this.lineLengthLimit = lineLengthLimit;

            this.readBuffer = new byte[bufferSize];
            this.wrapBuffer = new byte[bufferSize];
            this.surrBuffer = new byte[lineLengthLimit];

            FSDataInputStream fileStream = filePath.getFileSystem().open(filePath);
            this.gzipStream = new GZIPInputStream(new BufferedInputStream(fileStream, bufferSize), bufferSize);

            this.readBuffer = new byte[bufferSize];
            this.wrapBuffer = new byte[256];
            this.readPos = 0;
            this.limit = 0;
            this.end = false;
            fillBuffer(0);
        }

        @Override
        public BulkFormat.RecordIterator<RecordWithSource<String>> readBatch() throws IOException {
            if (!initialized) initialize();
            if (end) {
                return null;
            }
            List<RecordAndPosition<RecordWithSource<String>>> batch = new ArrayList<>();

            for (int i = 0; i < batchSize; i++) {
                boolean hasRecord;
                do {

                    hasRecord = readLine();
                    if (!hasRecord) {
                        end = true;
                        break;
                    }
                    currentLineNumber++;
                } while (skipEmptyLines && currLen == 0);

                if (hasRecord && currLen > 0) {
                    String line = new String(surrBuffer, currOffset, currLen, charset);
                    RecordWithSource<String> record = new RecordWithSource<>(line, split.path().getName());
                    batch.add(new RecordAndPosition<>(record, currentLineNumber, currentLineNumber));
                }
            }
            if (batch.isEmpty()) {
                return null;
            }

            return new BatchIterator(batch);
        }

        @Override
        public void close() throws IOException {
            wrapBuffer = null;
            readBuffer = null;
            if (gzipStream != null) {
                gzipStream.close();
            }
        }


        private boolean readLine() throws IOException {
            if (end) {
                return false;
            }
            int countInWrapBuffer = 0;
            int delimPos = 0;
            while (readPos < limit || fillBuffer(delimPos)) {
                int startPos = readPos - delimPos;

                while (readPos < limit && delimPos < delimiter.length) {
                    if (readBuffer[readPos] == delimiter[delimPos]) {
                        delimPos++;
                    } else {
                        readPos -= delimPos;
                        delimPos = 0;
                    }
                    readPos++;
                }

                if (delimPos == delimiter.length) {
                    int readBufferBytesRead = readPos - startPos;
                    int count = readBufferBytesRead - delimiter.length;

                    if (countInWrapBuffer > 0) {
                        if (wrapBuffer.length < countInWrapBuffer + count) {
                            byte[] nb = new byte[countInWrapBuffer + count];
                            System.arraycopy(wrapBuffer, 0, nb, 0, countInWrapBuffer);
                            wrapBuffer = nb;
                        }

                        if (count >= 0) {
                            System.arraycopy(readBuffer, 0, wrapBuffer, countInWrapBuffer, count);
                        }
                        setResult(wrapBuffer, 0, countInWrapBuffer + count);
                        return true;
                    } else {
                        setResult(wrapBuffer, startPos, count);
                        return true;
                    }
                }

                int count = limit - startPos;
                if (countInWrapBuffer + count > lineLengthLimit) {
                    throw new IOException("Line length exceeds the configured limit of " + lineLengthLimit + " bytes");
                }

                int bytesToMove = count - delimPos;
                if (wrapBuffer.length - countInWrapBuffer < bytesToMove) {
                    byte[] tmp = new byte[Math.max(wrapBuffer.length * 2, countInWrapBuffer + bytesToMove)];
                    System.arraycopy(wrapBuffer, 0, tmp, 0, countInWrapBuffer);
                    wrapBuffer = tmp;
                }
                System.arraycopy(readBuffer, startPos, wrapBuffer, countInWrapBuffer, bytesToMove);
                countInWrapBuffer += bytesToMove;

                System.arraycopy(readBuffer, readPos - delimPos, readBuffer, 0, delimPos);
            }
            if (countInWrapBuffer + delimPos > 0) {
                if (delimPos > 0) {
                    if (wrapBuffer.length - countInWrapBuffer < delimPos) {
                        byte[] tmp = new byte[countInWrapBuffer + delimPos];
                        System.arraycopy(wrapBuffer, 0, tmp, 0, countInWrapBuffer);
                        wrapBuffer = tmp;
                    }
                    System.arraycopy(readBuffer, 0, wrapBuffer, countInWrapBuffer, delimPos);
                    countInWrapBuffer += delimPos;
                }
                setResult(wrapBuffer, 0, countInWrapBuffer);
                return true;
            }
            return false;
        }

        private boolean fillBuffer(int offset) throws IOException {
            int maxReadLength = readBuffer.length - offset;

            int read = gzipStream.read(readBuffer, offset, maxReadLength);
            if (read == -1) {
                end = true;
                return false;
            }
            readPos = offset;
            limit = read + offset;
            return true;
        }

        private void initialize() throws IOException {
            if (initialized) return;
            initialized = true;
            for (int i = 0; i < numHeaderLinesToSkip; i++) {
                readLine();

            }


        }


        private static class BatchIterator implements RecordIterator<RecordWithSource<String>> {
            private final List<RecordAndPosition<RecordWithSource<String>>> batch;
            private int currentIndex = 0;

            public BatchIterator(List<RecordAndPosition<RecordWithSource<String>>> batch) {
                this.batch = batch;
            }

            @Override
            public RecordAndPosition<RecordWithSource<String>> next() {
                if (currentIndex < batch.size()) {
                    return batch.get(currentIndex++);
                }
                return null;
            }

            @Override
            public void releaseBatch() {
                batch.clear();
            }
        }

        public static class Builder {
            private Charset charset = StandardCharsets.UTF_8;
            private String lineSeparator = "\n";
            private boolean skipEmptyLines = false;
            private int numHeaderLinesToSkip = 0;
            private int bufferSize = 1048576;
            private int batchSize = 500;
            private int lineLengthLimit = Integer.MAX_VALUE;

            public Builder charset(Charset charset) {
                this.charset = charset;
                return this;
            }

            public Builder lineSeparator(String lineSeparator) {
                this.lineSeparator = lineSeparator;
                return this;
            }

            public Builder skipEmptyLines(boolean skipEmptyLines) {
                this.skipEmptyLines = skipEmptyLines;
                return this;
            }

            public Builder numHeaderLinesToSkip(int numHeaderLinesToSkip) {
                this.numHeaderLinesToSkip = numHeaderLinesToSkip;
                return this;
            }

            public Builder bufferSize(int bufferSize) {
                this.bufferSize = bufferSize;
                return this;
            }

            public Builder batchSize(int batchSize) {
                this.batchSize = batchSize;
                return this;
            }

            public Builder lineLengthLimit(int lineLengthLimit) {
                this.lineLengthLimit = lineLengthLimit;
                return this;
            }

            public GzipLineBulkFormat build() {
                String charsetName = charset.name();
                byte[] delimiter = lineSeparator.getBytes(charset);
                return new GzipLineBulkFormat(charsetName, delimiter, skipEmptyLines, numHeaderLinesToSkip, bufferSize, batchSize, lineLengthLimit);
            }
        }
    }
}
