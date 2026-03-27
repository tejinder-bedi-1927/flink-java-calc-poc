package com.example.core.custom;

import com.example.core.model.RecordWithSource;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.connector.file.src.util.RecordAndPosition;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.Path;

import java.io.IOException;
import java.io.Serializable;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.List;

public class TextLineBulkFormat implements BulkFormat<RecordWithSource<String>, FileSourceSplit>, Serializable {

    private static final long serialVersionUID = 1L;

    private final String charsetName;
    private final byte[] delimiter;
    private final boolean skipEmptyLines;
    private final int numHeaderLinesToSkip;
    private final int bufferSize;
    private final int batchSize;
    private final int lineLengthLimit;

    public TextLineBulkFormat(String charsetName, byte[] delimiter, boolean skipEmptyLines, int numHeaderLinesToSkip, int bufferSize, int batchSize, int lineLengthLimit) {

        this.charsetName = charsetName;
        this.delimiter = delimiter;
        this.skipEmptyLines = skipEmptyLines;
        this.numHeaderLinesToSkip = numHeaderLinesToSkip;
        this.bufferSize = bufferSize > 0 ? bufferSize : 1048576; // Default 1MB
        this.batchSize = batchSize;
        this.lineLengthLimit = lineLengthLimit;
    }

    private Charset getCharset() {
        return Charset.forName(charsetName);
    }

    @Override
    public BulkFormat.Reader<RecordWithSource<String>> createReader(Configuration config, FileSourceSplit split) throws IOException {

        return new DelimitedReader(split, getCharset(), delimiter, skipEmptyLines, numHeaderLinesToSkip, bufferSize, batchSize, lineLengthLimit);
    }

    @Override
    public BulkFormat.Reader<RecordWithSource<String>> restoreReader(Configuration config, FileSourceSplit split) throws IOException {

        throw new IOException("Operation not supported");
    }

    @Override
    public boolean isSplittable() {
        return true;
    }

    @Override
    public TypeInformation<RecordWithSource<String>> getProducedType() {
        return TypeInformation.of(new TypeHint<RecordWithSource<String>>() {
        });
    }

    private static class DelimitedReader implements BulkFormat.Reader<RecordWithSource<String>> {

        private final FileSourceSplit split;
        private final Path filePath;
        private final long splitStart;
        private final long splitEnd;
        private final Charset charset;
        private final byte[] delimiter;
        private final boolean skipEmptyLines;
        private final int numHeaderLinesToSkip;
        private final int batchSize;
        private final int lineLengthLimit;

        private FSDataInputStream stream;

        // Buffers - EXACTLY like DelimitedInputFormat
        private byte[] readBuffer;
        private byte[] wrapBuffer;
        private int readPos;
        private int limit;

        // Current record - EXACTLY like DelimitedInputFormat
        private byte[] currBuffer;
        private int currOffset;
        private int currLen;

        private int bufferSize;
        // State
        private long offset;
        private long splitLength;
        private boolean overLimit;
        private boolean end;

        private long recordIndex = 0;
        private boolean initialized = false;

        public DelimitedReader(FileSourceSplit split, Charset charset, byte[] delimiter, boolean skipEmptyLines,
                               int numHeaderLinesToSkip, int bufferSize, int batchSize, int lineLengthLimit) throws IOException {

            this.split = split;
            this.filePath = split.path();
            this.splitStart = split.offset();
            this.splitEnd = splitStart + split.length();
            this.charset = charset;
            this.delimiter = delimiter;
            this.skipEmptyLines = skipEmptyLines;
            this.numHeaderLinesToSkip = numHeaderLinesToSkip;
            this.batchSize = batchSize;
            this.lineLengthLimit = lineLengthLimit;

            // Initialize exactly like DelimitedInputFormat
            this.bufferSize = bufferSize;
            this.splitLength = split.length();
            this.offset = splitStart;

            // Open stream
            this.stream = filePath
                    .getFileSystem()
                    .open(filePath);

            // Initialize buffers
            initBuffers();

            if (splitStart != 0) {
                this.stream.seek(this.offset);
                readLine(); // Skip partial line at start
                if (this.overLimit) {
                    this.end = true;
                }
            } else {
                fillBuffer(0);
            }
        }

        /**
         * Initialize buffers - EXACTLY like DelimitedInputFormat.initBuffers()
         */
        private void initBuffers() {
            if (this.bufferSize <= this.delimiter.length) {
                throw new IllegalArgumentException("Buffer size must be greater than delimiter length.");
            }

            if (this.readBuffer == null || this.readBuffer.length != this.bufferSize) {
                this.readBuffer = new byte[this.bufferSize];
            }

            if (this.wrapBuffer == null || this.wrapBuffer.length < 256) {
                this.wrapBuffer = new byte[256];
            }

            this.readPos = 0;
            this.limit = 0;
            this.overLimit = false;
            this.end = false;
        }

        private void initialize() throws IOException {
            if (initialized) {
                return;
            }
            initialized = true;

            // Skip header lines (only for first split)
            if (splitStart == 0) {
                for (int i = 0; i < numHeaderLinesToSkip; i++) {
                    if (!readLine()) {
                        break;
                    }
                }
            }
        }

        @Override
        public RecordIterator<RecordWithSource<String>> readBatch() throws IOException {
            if (!initialized) {
                initialize();
            }

            if (end) {
                return null;
            }

            List<RecordAndPosition<RecordWithSource<String>>> batch = new ArrayList<>(batchSize);
            for (int i = 0; i < batchSize; i++) {
                boolean hasRecord;
                do {
                    hasRecord = readLine();
                    if (!hasRecord) {
                        end = true;
                        break;
                    }
                    recordIndex++;
                } while (skipEmptyLines && currLen == 0);

                if (hasRecord && currLen > 0) {
                    // Convert bytes to string
                    String line = new String(currBuffer, currOffset, currLen, charset);

                    RecordWithSource<String> record = new RecordWithSource<>(line, split
                            .path()
                            .getName());

                    batch.add(new RecordAndPosition<>(record, offset, recordIndex));
                }
            }

            if (batch.isEmpty()) {
                return null;
            }

            return new BatchIterator(batch);
        }

        private boolean readLine() throws IOException {
            if (stream == null || overLimit) {
                return false;
            }

            int countInWrapBuffer = 0;
            int delimPos = 0;

            while (readPos < limit || fillBuffer(delimPos)) {
                int startPos = readPos - delimPos;

                // Find delimiter
                while (readPos < limit && delimPos < delimiter.length) {
                    if (readBuffer[readPos] == delimiter[delimPos]) {
                        delimPos++;
                    } else {
                        delimPos = 0;
                    }
                    readPos++;
                }

                // Check if we found complete delimiter
                if (delimPos == delimiter.length) {
                    // Found delimiter
                    int readBufferBytesRead = readPos - startPos;
                    offset += countInWrapBuffer + readBufferBytesRead;

                    int count = readBufferBytesRead - delimiter.length;

                    if (countInWrapBuffer > 0) {
                        // Data spans multiple buffers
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
                        // Data in single buffer
                        setResult(readBuffer, startPos, count);
                        return true;
                    }
                }

                // No complete delimiter found - copy to wrap buffer
                int count = limit - startPos;

                // Check line length limit
                if (countInWrapBuffer + count > lineLengthLimit) {
                    throw new IOException("Record length exceeded limit (" + lineLengthLimit + ").");
                }

                // Copy remaining bytes to wrap buffer
                int bytesToMove = count - delimPos;
                if (wrapBuffer.length - countInWrapBuffer < bytesToMove) {
                    byte[] tmp = new byte[Math.max(wrapBuffer.length * 2, countInWrapBuffer + bytesToMove)];
                    System.arraycopy(wrapBuffer, 0, tmp, 0, countInWrapBuffer);
                    wrapBuffer = tmp;
                }

                System.arraycopy(readBuffer, startPos, wrapBuffer, countInWrapBuffer, bytesToMove);
                countInWrapBuffer += bytesToMove;

                // Copy partial delimiter match to beginning of read buffer
                System.arraycopy(readBuffer, readPos - delimPos, readBuffer, 0, delimPos);
            }

            // End of split/file - return any remaining data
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

                offset += countInWrapBuffer;
                setResult(wrapBuffer, 0, countInWrapBuffer);
                return true;
            }

            return false;

        }


        /**
         * Set current record - EXACTLY like DelimitedInputFormat
         */
        private void setResult(byte[] buffer, int offset, int len) {
            this.currBuffer = buffer;
            this.currOffset = offset;
            this.currLen = len;
        }

        /**
         * Fill buffer - EXACTLY like DelimitedInputFormat.fillBuffer()
         */
        private boolean fillBuffer(int offset) throws IOException {
            int maxReadLength = readBuffer.length - offset;

            if (splitLength == -1) {
                // Unsplit file
                int read = stream.read(readBuffer, offset, maxReadLength);
                if (read == -1) {
                    stream.close();
                    stream = null;
                    return false;
                }

                readPos = offset;
                limit = read + offset;
                return true;
            } else {
                // Split file
                int toRead;
                if (splitLength > 0) {
                    toRead = splitLength > maxReadLength ? maxReadLength : (int) splitLength;
                } else {
                    toRead = maxReadLength;
                    overLimit = true;
                }

                int read = stream.read(readBuffer, offset, toRead);
                if (read == -1) {
                    stream.close();
                    stream = null;
                    return false;
                }

                splitLength -= read;
                readPos = offset;
                limit = read + offset;
                return true;
            }
        }

        @Override
        public void close() throws IOException {
            wrapBuffer = null;
            readBuffer = null;
            if (stream != null) {
                stream.close();
            }
        }

//
//        @Override
//        public RecordIterator<RecordWithSource<String>> readBatch() throws IOException {
//
//            if (!initialized) {
//                initialize();
//            }
//
//            if (end) {
//                return null;
//            }
//
//            List<RecordAndPosition<RecordWithSource<String>>> batch = new ArrayList<>(batchSize);
//
//            for (int i = 0; i < batchSize; i++) {
//
//                boolean hasRecord;
//                do {
//                    hasRecord = readLine();
//                    if (!hasRecord) {
//                        end = true;
//                        break;
//                    }
//
//                    recordIndex++;
//
//                } while (skipEmptyLines && currLen == 0);
//
//                if (!hasRecord) {
//                    break;
//                }
//
//                // Convert bytes → String
//                String line = new String(currBuffer, currOffset, currLen, charset);
//
//                RecordWithSource<String> record = new RecordWithSource<>(line, split.path().toString());
//
//                batch.add(new RecordAndPosition<>(record, offset, recordIndex));
//            }
//
//            if (batch.isEmpty()) {
//                return null;
//            }
//
//            return new BatchIterator(batch);
//        }
//
//        @Override
//        public void close() throws IOException {
//            wrapBuffer = null;
//            readBuffer = null;
//            if (stream != null) {
//                stream.close();
//            }
//        }
//
//        /**
//         * Read line - EXACT copy of DelimitedInputFormat.readLine()
//         * Handles all edge cases.
//         */
//        private boolean readLine() throws IOException {
//
//            if (stream == null || overLimit) {
//                return false;
//            }
//
//            int countInWrapBuffer = 0;
//            int delimPos = 0;
//
//            while (true) {
//
//                if (readPos >= limit) {
//                    if (!fillBuffer(readPos)) {
//                        return false;
//                    }
//                }
//
//                int startPos = readPos;
//
//                // Find delimiter
//                while (readPos < limit && delimPos < delimiter.length) {
//                    if (readBuffer[readPos] == delimiter[delimPos]) {
//                        delimPos++;
//                    } else {
//                        delimPos = 0;
//                    }
//                    readPos++;
//                }
//
//                // Found delimiter
//                if (delimPos == delimiter.length) {
//
//                    int readBytes = readPos - startPos;
//                    int count = readBytes - delimiter.length;
//
//                    if (countInWrapBuffer > 0) {
//                        // Data spans multiple buffers
//                        if (wrapBuffer.length < countInWrapBuffer + count) {
//                            byte[] tmp = new byte[countInWrapBuffer + count];
//                            System.arraycopy(wrapBuffer, 0, tmp, 0, countInWrapBuffer);
//                            wrapBuffer = tmp;
//                        }
//
//                        if (count > 0) {
//                            System.arraycopy(readBuffer, startPos, wrapBuffer, countInWrapBuffer, count);
//                        }
//
//                        currBuffer = wrapBuffer;
//                        currOffset = 0;
//                        currLen = countInWrapBuffer + count;
//                        return true;
//                    } else {
//                        // Data in single buffer
//                        currBuffer = readBuffer;
//                        currOffset = startPos;
//                        currLen = count;
//                        return true;
//                    }
//                }
//            }
//        }
//
//        private void initialize() throws IOException {
//
//            if (initialized) {
//                return;
//            }
//
//            initialized = true;
//
//            // Skip header lines (only for first split)
//            if (splitStart == 0) {
//                for (int i = 0; i < numHeaderLinesToSkip; i++) {
//                    if (!readLine()) {
//                        break;
//                    }
//                }
//            }
//        }
//
//        /**
//         * Initialize buffers - EXACTLY like DelimitedInputFormat.initBuffers()
//         */
//        private void initBuffers() {
//
//            if (this.bufferSize <= this.delimiter.length) {
//                throw new IllegalArgumentException("Buffer size must be greater than delimiter length.");
//            }
//
//            if (this.readBuffer == null || this.readBuffer.length != this.bufferSize) {
//                this.readBuffer = new byte[this.bufferSize];
//            }
//
//            if (this.wrapBuffer == null || this.wrapBuffer.length < 256) {
//                this.wrapBuffer = new byte[256];
//            }
//
//            this.readPos = 0;
//            this.limit = 0;
//            this.overLimit = false;
//            this.end = false;
//        }
//
//        private boolean fillBuffer(int offset) throws IOException {
//            int maxReadLength = readBuffer.length - offset;
//            if (splitLength == -1) {
//                //Unsplit file
//                int read = stream.read(readBuffer, offset, maxReadLength);
//                if (read == -1) {
//                    stream.close();
//                    stream = null;
//                    return false;
//                }
//                readPos = offset;
//                limit = read + offset;
//                return true;
//            } else {
//                int toRead;
//                if (splitLength > 0) {
//                    toRead = splitLength > maxReadLength ? maxReadLength : (int) splitLength;
//                } else {
//                    toRead = maxReadLength;
//                    overLimit = true;
//                }
//                int read = stream.read(readBuffer, offset, toRead);
//                if (read == -1) {
//                    stream.close();
//                    stream = null;
//                    return false;
//                }
//                splitLength -= read;
//                readPos = offset;
//                limit = read + offset;
//                return true;
//            }
//        }
    }

    /**
     * Iterator over batch
     */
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

        private Charset charset = java.nio.charset.StandardCharsets.UTF_8;
        private String lineSeparator = "\n";
        private boolean skipEmptyLines = false;
        private int numHeaderLinesToSkip = 0;
        private int bufferSize = 1048576; // 1MB default like DelimitedInputFormat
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

        public Builder skipEmptyLines(boolean skip) {
            this.skipEmptyLines = skip;
            return this;
        }

        public Builder skipHeaderLines(int lines) {
            this.numHeaderLinesToSkip = lines;
            return this;
        }

        public Builder bufferSize(int size) {
            this.bufferSize = size;
            return this;
        }

        public Builder batchSize(int size) {
            this.batchSize = size;
            return this;
        }

        public Builder lineLengthLimit(int limit) {
            this.lineLengthLimit = limit;
            return this;
        }

        public TextLineBulkFormat build() {
            byte[] delimiterBytes = lineSeparator.getBytes(charset);

            return new TextLineBulkFormat(charset.name(), delimiterBytes, skipEmptyLines, numHeaderLinesToSkip, bufferSize, batchSize,
                    lineLengthLimit);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

}

