package jsondb.storage.index;

import com.fasterxml.jackson.databind.JsonNode;
import jsondb.core.model.FieldType;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Encodes field values to byte-comparable keys for RocksDB range scans.
 *
 * Encoding rules:
 *   STRING  — raw UTF-8 bytes (lexicographic order is preserved)
 *   INTEGER — 8-byte big-endian with sign bit flipped (negative numbers sort before positive)
 *   FLOAT   — 8-byte IEEE 754 with sign-bit adjustment (full numeric order preserved)
 *   BOOLEAN — 1 byte: 0x00 = false, 0x01 = true
 */
public class TypedKeyEncoder {

    private TypedKeyEncoder() {}

    public static byte[] encode(FieldType type, Object value) {
        return switch (type) {
            case STRING  -> ((String) value).getBytes(StandardCharsets.UTF_8);
            case INTEGER -> encodeSignedLong(((Number) value).longValue());
            case FLOAT   -> encodeDouble(((Number) value).doubleValue());
            case BOOLEAN -> new byte[]{ ((Boolean) value) ? (byte) 0x01 : (byte) 0x00 };
            default      -> throw new IllegalArgumentException("Cannot index type: " + type);
        };
    }

    public static Object decode(FieldType type, byte[] key) {
        return switch (type) {
            case STRING  -> new String(key, StandardCharsets.UTF_8);
            case INTEGER -> decodeSignedLong(key);
            case FLOAT   -> decodeDouble(key);
            case BOOLEAN -> key[0] != 0;
            default      -> throw new IllegalArgumentException("Cannot decode type: " + type);
        };
    }

    /** Converts a {@link JsonNode} to the Java type appropriate for the given {@link FieldType}. */
    public static Object jsonToObject(FieldType type, JsonNode node) {
        if (node == null || node.isNull()) return null;
        return switch (type) {
            case STRING  -> node.asText();
            case INTEGER -> node.asLong();
            case FLOAT   -> node.asDouble();
            case BOOLEAN -> node.asBoolean();
            default      -> node.asText();
        };
    }

    // ---- helpers ----

    /**
     * Flip the sign bit so negative longs sort before positive longs when the byte
     * array is compared as unsigned.
     */
    private static byte[] encodeSignedLong(long v) {
        long encoded = v ^ Long.MIN_VALUE;   // flip sign bit
        ByteBuffer buf = ByteBuffer.allocate(Long.BYTES);
        buf.putLong(encoded);
        return buf.array();
    }

    private static long decodeSignedLong(byte[] key) {
        long encoded = ByteBuffer.wrap(key).getLong();
        return encoded ^ Long.MIN_VALUE;
    }

    /**
     * IEEE 754 double with sign-adjustment:
     *   positive: flip sign bit only (0 → 0x8000...)
     *   negative: flip all bits      (preserve full ordering)
     */
    private static byte[] encodeDouble(double v) {
        long bits = Double.doubleToRawLongBits(v);
        long encoded = (bits < 0) ? ~bits : (bits ^ Long.MIN_VALUE);
        ByteBuffer buf = ByteBuffer.allocate(Long.BYTES);
        buf.putLong(encoded);
        return buf.array();
    }

    private static double decodeDouble(byte[] key) {
        long encoded = ByteBuffer.wrap(key).getLong();
        long bits = (encoded < 0) ? (encoded ^ Long.MIN_VALUE) : ~encoded;
        return Double.longBitsToDouble(bits);
    }
}
