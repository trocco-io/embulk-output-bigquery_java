package org.embulk.output.bigquery_java.converter;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.BigIntegerNode;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.format.DateTimeParseException;
import java.util.Iterator;
import java.util.Map;
import org.embulk.output.bigquery_java.BigqueryUtil;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.output.bigquery_java.converter.time.TimeOptionException;
import org.embulk.output.bigquery_java.exception.BigqueryNotSupportedTypeException;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;

public class BigqueryStringConverter {
  private static final int DEFAULT_SCALE = 9;

  public static void convertAndSet(
      ObjectNode node,
      String name,
      String src,
      BigqueryColumnOptionType bigqueryColumnOptionType,
      BigqueryColumnOption columnOption,
      RubyCompatibleTimeParserFactory timeParserFactory) {
    switch (bigqueryColumnOptionType) {
      case BOOLEAN:
        // "true" and "false" as they are, in lower case, and nothing else: ruby compares the
        // value with the two.
        if (src == null) {
          node.putNull(name);
        } else if (src.equals("true")) {
          node.put(name, true);
        } else if (src.equals("false")) {
          node.put(name, false);
        } else {
          throw new BigqueryTypeCastException(
              String.format("%s cannot be converted to BOOLEAN", src));
        }
        break;
      case INTEGER:
        // As ruby's Integer() reads it (see RubyNumber), of any size: one that an INTEGER can't
        // hold is for BigQuery to refuse, as it is with ruby.
        if (src == null) {
          node.putNull(name);
        } else {
          node.set(name, toIntegerNode(src));
        }
        break;
      case FLOAT:
        // As ruby's Float() reads it (see RubyNumber).
        if (src == null) {
          node.putNull(name);
        } else {
          node.set(name, toFloatNode(src));
        }
        break;
      case STRING:
        node.put(name, src);
        break;
      case TIMESTAMP:
      case DATETIME:
      case DATE:
        {
          // Read as ruby does (see RubyCompatibleTimeParser): the wall clock as written, with
          // an offset in the input swapped for `timezone` rather than applied.
          if (src == null) {
            node.putNull(name);
            break;
          }
          String converted =
              convertTime(
                  src,
                  bigqueryColumnOptionType,
                  timeParserFactory.parserFor(columnOption, bigqueryColumnOptionType));
          // Null: no timestamp_format, and users must care of BQ format by themselves.
          node.put(name, converted == null ? src : converted);
          break;
        }
      case RECORD:
        if (src == null) {
          node.putNull(name);
        } else {
          try {
            JsonNode parsed = readRecord(src);
            if (columnOption != null && columnOption.getFields().isPresent()) {
              parsed =
                  BigqueryRecordConverter.convertRecordValue(
                      parsed,
                      columnOption.getFields().get(),
                      timeParserFactory,
                      scaleOf(columnOption));
            }
            node.set(name, BigqueryRecordConverter.requireWritable(parsed));
          } catch (TimeOptionException e) {
            // A nested field's parser that can't be built (its timezone or pattern): the
            // configuration error it is, not a value's, as convertTime() promises.
            throw e;
          } catch (Exception e) {
            throw new BigqueryTypeCastException(
                String.format("%s cannot be converted to RECORD: %s", src, e.getMessage()));
          }
        }
        break;
      case NUMERIC:
        // As ruby's BigDecimal() reads it (see RubyDecimal), which refuses no text, and rounded
        // up to `scale` digits after the point.
        if (src == null) {
          node.putNull(name);
        } else {
          node.set(name, toNumericNode(src, scaleOf(columnOption)));
        }
        break;
      default:
        throw new BigqueryNotSupportedTypeException("Invalid data convert for String");
    }
  }

  // The reading of a string as `type`, TIMESTAMP, DATETIME or DATE, with the option's parser (its
  // timestamp_format and timezone, RubyCompatibleTimeParserFactory.parserFor()): ruby's
  // string_converter,
  // which a field nested in a RECORD goes through too (BigqueryRecordConverter). Null when the
  // value is to be left as it is, a TIMESTAMP or DATETIME with no timestamp_format to read it
  // with. A value the pattern doesn't read is a BigqueryTypeCastException (ruby:
  // with_typecast_error); anything else is about the pattern or the timezone, and goes up as
  // the configuration error it is.
  static String convertTime(
      String src, BigqueryColumnOptionType type, RubyCompatibleTimeParser parser) {
    try {
      return parser.convert(src, type);
    } catch (DateTimeParseException e) {
      throw new BigqueryTypeCastException(
          String.format("%s cannot be converted to %s: %s", src, type, e.getMessage()));
    }
  }

  // ruby's string_converter for an INTEGER, which a field nested in a RECORD goes through too
  // (BigqueryRecordConverter).
  static JsonNode toIntegerNode(String src) {
    try {
      return integerNode(RubyNumber.integer(src));
    } catch (NumberFormatException e) {
      throw new BigqueryTypeCastException(String.format("%s cannot be converted to INTEGER", src));
    }
  }

  // The text of a RECORD, as ruby's JSON.parse reads it: one object or one array and nothing
  // after it, so "5", "null", an empty text and {"a":1}{"b":2} are refused. A backslash before a
  // character that makes no escape with it is dropped there ("it\'s"), so it is here.
  private static JsonNode readRecord(String src) throws IOException {
    ObjectMapper mapper = BigqueryUtil.getObjectMapper();
    try (JsonParser parser = mapper.getFactory().createParser(withoutComments(src))) {
      parser.enable(JsonParser.Feature.ALLOW_BACKSLASH_ESCAPING_ANY_CHARACTER);
      JsonNode parsed = mapper.readTree(parser);
      if (parsed == null || !parsed.isContainerNode()) {
        throw new IOException("not an object or an array");
      }
      if (parser.nextToken() != null) {
        throw new IOException("text after the value");
      }
      requirePairedSurrogates(parsed);
      return parsed;
    }
  }

  // ruby's parser reads no more than this many objects and arrays one inside another.
  private static final int MAX_NESTING_READ = 100;

  // A comment is a blank to ruby's parser: /* to the next */, and // to the end of the line. One
  // that doesn't end is refused, and that is a // on the last line too when no newline follows it.
  // What the parser here would read and ruby's refuses is refused on the way: a value nested too
  // deep, and a control character after a backslash.
  private static String withoutComments(String src) throws IOException {
    StringBuilder out = new StringBuilder(src.length());
    boolean inString = false;
    int depth = 0;
    for (int at = 0; at < src.length(); at++) {
      char c = src.charAt(at);
      if (inString) {
        out.append(c);
        if (c == '\\' && at + 1 < src.length()) {
          char escaped = src.charAt(++at);
          if (escaped < ' ') {
            throw new IOException("a control character after a backslash");
          }
          out.append(escaped);
        } else if (c == '"') {
          inString = false;
        }
      } else if (c == '/' && at + 1 < src.length() && src.charAt(at + 1) == '*') {
        at = endOfComment(src, "*/", at + 2) + 1;
        out.append(' ');
      } else if (c == '/' && at + 1 < src.length() && src.charAt(at + 1) == '/') {
        at = endOfComment(src, "\n", at + 2);
        out.append(' ');
      } else {
        if (c == '[' || c == '{') {
          if (++depth > MAX_NESTING_READ) {
            throw new IOException("nesting of " + depth + " is too deep");
          }
        } else if (c == ']' || c == '}') {
          depth--;
        }
        out.append(c);
        inString = c == '"';
      }
    }
    return out.toString();
  }

  private static int endOfComment(String src, String end, int from) throws IOException {
    int at = src.indexOf(end, from);
    if (at < 0) {
      throw new IOException("a comment that does not end");
    }
    return at;
  }

  // Half of a surrogate pair written alone ("\ud83d") is refused, as ruby's parser refuses it.
  private static void requirePairedSurrogates(JsonNode value) throws IOException {
    if (value.isTextual()) {
      requirePairedSurrogates(value.textValue());
    } else if (value.isObject()) {
      Iterator<Map.Entry<String, JsonNode>> entries = value.fields();
      while (entries.hasNext()) {
        Map.Entry<String, JsonNode> entry = entries.next();
        requirePairedSurrogates(entry.getKey());
        requirePairedSurrogates(entry.getValue());
      }
    } else if (value.isArray()) {
      for (JsonNode element : value) {
        requirePairedSurrogates(element);
      }
    }
  }

  private static void requirePairedSurrogates(String text) throws IOException {
    for (int at = 0; at < text.length(); at++) {
      char c = text.charAt(at);
      if (Character.isHighSurrogate(c)
          && at + 1 < text.length()
          && Character.isLowSurrogate(text.charAt(at + 1))) {
        at++;
      } else if (Character.isSurrogate(c)) {
        throw new IOException("half of a surrogate pair");
      }
    }
  }

  // BigIntegerNode.valueOf(), not the factory: the factory method returns another type in a later
  // Jackson, and code compiled with this one would not link there.
  static JsonNode integerNode(BigInteger value) {
    JsonNodeFactory factory = BigqueryUtil.getObjectMapper().getNodeFactory();
    return value.bitLength() < Long.SIZE
        ? factory.numberNode(value.longValue())
        : BigIntegerNode.valueOf(value);
  }

  // ruby's string_converter for a FLOAT, likewise.
  static JsonNode toFloatNode(String src) {
    try {
      return floatNode(RubyNumber.toFloat(src), src);
    } catch (NumberFormatException e) {
      throw new BigqueryTypeCastException(String.format("%s cannot be converted to FLOAT", src));
    }
  }

  // An infinity has no JSON: ruby reads a text too large as one and then fails to write the row.
  // Refused here as a value that can't be converted.
  static JsonNode floatNode(double value, Object src) {
    if (Double.isInfinite(value)) {
      throw new BigqueryTypeCastException(String.format("%s cannot be converted to FLOAT", src));
    }
    return BigqueryUtil.getObjectMapper().getNodeFactory().numberNode(value);
  }

  // The scale a NUMERIC is rounded to. 9 with no option: BigQuery's NUMERIC has a scale of 9.
  static int scaleOf(BigqueryColumnOption columnOption) {
    return columnOption != null ? columnOption.getScale() : DEFAULT_SCALE;
  }

  // ruby's string_converter for a NUMERIC, which a field nested in a RECORD goes through too
  // (BigqueryRecordConverter).
  static JsonNode toNumericNode(String src, int scale) {
    return numericNode(RubyDecimal.parse(src), scale);
  }

  // The number rounded up to `scale` digits after the point, and written with no zero at its
  // end, "1.5" and "1E+2": as the Jackson this ships with always wrote it (a later one keeps the
  // zeros, so they are stripped here), and as ruby does, in a string. A NaN and an infinity are
  // the strings ruby writes, "NaN" and "Infinity", for BigQuery to refuse.
  static JsonNode numericNode(RubyDecimal decimal, int scale) {
    RubyDecimal rounded = decimal.roundCeiling(scale);
    if (!rounded.isFinite()) {
      return TextNode.valueOf(rounded.toString());
    }
    return DecimalNode.valueOf(withoutTrailingZeros(rounded.value()));
  }

  // BigDecimal can't strip the zeros of a number at the end of its exponent's range
  // ("100e2147483647"), which it can still hold: that one is written with them.
  private static BigDecimal withoutTrailingZeros(BigDecimal value) {
    if (value.signum() == 0) {
      return BigDecimal.ZERO;
    }
    try {
      return value.stripTrailingZeros();
    } catch (ArithmeticException e) {
      return value;
    }
  }
}
