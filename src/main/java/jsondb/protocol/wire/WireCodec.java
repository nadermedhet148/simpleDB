package jsondb.protocol.wire;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

/**
 * Length-prefixed binary framing over TCP.
 *
 * Frame layout:
 *   [0xDB][0x01][length: 4 bytes big-endian][payload: N bytes UTF-8 JSON]
 */
public class WireCodec {

    public static final byte MAGIC_1 = (byte) 0xDB;
    public static final byte MAGIC_2 = (byte) 0x01;
    public static final int  MAX_PAYLOAD_BYTES = 64 * 1024 * 1024; // 64 MB

    private WireCodec() {}

    /**
     * Reads one complete frame from the stream.
     * Blocks until a full frame is available or the connection is closed.
     *
     * @throws EOFException if the connection closed cleanly before a frame completed
     * @throws IOException  on protocol error or I/O failure
     */
    public static byte[] readPayload(InputStream in) throws IOException {
        // Magic
        int m1 = in.read();
        int m2 = in.read();
        if (m1 == -1) throw new EOFException("Connection closed");
        if (m2 == -1) throw new EOFException("Connection closed mid-magic");
        if ((byte) m1 != MAGIC_1 || (byte) m2 != MAGIC_2) {
            throw new IOException(
                String.format("Bad magic bytes: 0x%02X 0x%02X (expected 0xDB 0x01)", m1, m2));
        }

        // Length (4 bytes, big-endian unsigned)
        byte[] lenBuf = readFully(in, 4);
        int length = ((lenBuf[0] & 0xFF) << 24)
                   | ((lenBuf[1] & 0xFF) << 16)
                   | ((lenBuf[2] & 0xFF) << 8)
                   |  (lenBuf[3] & 0xFF);

        if (length <= 0 || length > MAX_PAYLOAD_BYTES) {
            throw new IOException("Invalid payload length: " + length);
        }

        return readFully(in, length);
    }

    /**
     * Writes one frame to the stream and flushes.
     */
    public static void writePayload(OutputStream out, byte[] payload) throws IOException {
        int length = payload.length;
        out.write(MAGIC_1);
        out.write(MAGIC_2);
        out.write((length >>> 24) & 0xFF);
        out.write((length >>> 16) & 0xFF);
        out.write((length >>>  8) & 0xFF);
        out.write( length         & 0xFF);
        out.write(payload);
        out.flush();
    }

    // Reads exactly `count` bytes, blocking until all arrive.
    private static byte[] readFully(InputStream in, int count) throws IOException {
        byte[] buf  = new byte[count];
        int read = 0;
        while (read < count) {
            int n = in.read(buf, read, count - read);
            if (n == -1) throw new EOFException("Connection closed after " + read + "/" + count + " bytes");
            read += n;
        }
        return buf;
    }
}
