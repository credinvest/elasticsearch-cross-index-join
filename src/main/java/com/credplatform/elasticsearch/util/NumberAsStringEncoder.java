package com.credplatform.elasticsearch.util;

// we use this class to encode as strings in a sortable way, keeping the same behaviour as sorting numbers
public abstract class NumberAsStringEncoder {

    private static final int PADDING_LENGTH = 20;

    public static String encodeToString(Number number) {

        if (number == null) {
            return null;
        }

        if (number instanceof Double || number instanceof Float) {
            return encodeDoubleToString(number.doubleValue());
        }

        return encodeLongToString(number.longValue());

    }

    private static String encodeDoubleToString(double value) {
        if (Double.isNaN(value))
            return "-";
        if (Double.isInfinite(value)) {
            return value > 0 ? "Infinity" : "-Infinity";
        }

        // Handle sign explicitly for consistent ordering
        boolean isNegative = value < 0 || (value == 0.0 && Double.doubleToRawLongBits(value) < 0);
        double absValue = Math.abs(value);

        // Split into integer and fractional parts
        long integerPart = (long) absValue;
        double fractionalPart = absValue - integerPart;

        // Format with zero padding
        String integerStr = String.format("%0" + PADDING_LENGTH + "d", integerPart);
        String fractionalStr = String.format("%.15f", fractionalPart).substring(2); // Remove "0."

        String result = integerStr + "." + fractionalStr;

        // For negative numbers, use complement representation for correct sorting
        if (isNegative) {
            return "0" + complementString(result);
        } else {
            return "1" + result;
        }
    }

    private static String encodeLongToString(long value) {
        // Handle sign explicitly for consistent ordering
        boolean isNegative = value < 0;

        // Handle Long.MIN_VALUE specially to avoid overflow issues
        String absValueStr;
        if (value == Long.MIN_VALUE) {
            // Long.MIN_VALUE = -9223372036854775808
            // Its absolute value cannot be represented as a long
            absValueStr = "9223372036854775808";
        } else {
            long absValue = Math.abs(value);
            absValueStr = Long.toString(absValue);
        }

        // Format with zero padding - pad manually since %0s is invalid
        String result;
        if (absValueStr.length() < PADDING_LENGTH) {
            // Pad with leading zeros
            int zerosNeeded = PADDING_LENGTH - absValueStr.length();
            result = "0".repeat(zerosNeeded) + absValueStr;
        } else {
            result = absValueStr;
        }

        // For negative numbers, use complement representation for correct sorting
        if (isNegative) {
            return "0" + complementString(result);
        } else {
            return "1" + result;
        }
    }

    private static String complementString(String numStr) {
        StringBuilder complement = new StringBuilder();
        for (char c : numStr.toCharArray()) {
            if (Character.isDigit(c)) {
                complement.append((char) ('9' - c + '0'));
            } else {
                complement.append(c); // Keep non-digit characters unchanged
            }
        }
        return complement.toString();
    }

    public static Number decodeString(String string) {
        if ("-".equals(string) || "NaN".equals(string))
            return Double.NaN;
        if ("Infinity".equals(string))
            return Double.POSITIVE_INFINITY;
        if ("-Infinity".equals(string))
            return Double.NEGATIVE_INFINITY;

        int decimalIndex = string.indexOf('.');

        if (string.length() < 2) {
            throw new IllegalArgumentException("Invalid formatted string: " + string);
        }

        char signPrefix = string.charAt(0);
        String numberPart = string.substring(1);

        boolean isNegative = (signPrefix == '0');

        if (isNegative) {
            // Reverse the complement
            numberPart = reverseComplementString(numberPart);
        }

        // Remove leading zeros from integer part
        if (decimalIndex > 0) {
            String integerPart = numberPart.substring(0, decimalIndex);
            String fractionalPart = numberPart.substring(decimalIndex);

            // Remove leading zeros
            integerPart = integerPart.replaceFirst("^0+", "");
            if (integerPart.isEmpty()) {
                integerPart = "0";
            }

            numberPart = integerPart + fractionalPart;
        } else {
            // Remove leading zeros for integer-only case too
            numberPart = numberPart.replaceFirst("^0+", "");
            if (numberPart.isEmpty()) {
                numberPart = "0";
            }
        }

        Number result = null;

        if (decimalIndex > 0) {
            result = Double.parseDouble(numberPart);
            result = isNegative ? -((Double) result) : result;
        } else {
            // Special handling for Long.MIN_VALUE case
            if (isNegative && "9223372036854775808".equals(numberPart)) {
                result = Long.MIN_VALUE;
            } else {
                result = Long.parseLong(numberPart);
                result = isNegative ? -((Long) result) : result;
            }
        }

        return result;
    }

    private static String reverseComplementString(String complementStr) {
        StringBuilder original = new StringBuilder();
        for (char c : complementStr.toCharArray()) {
            if (Character.isDigit(c)) {
                original.append((char) ('9' - c + '0'));
            } else {
                original.append(c); // Keep decimal points, etc.
            }
        }
        return original.toString();
    }
}
