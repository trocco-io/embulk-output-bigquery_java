package org.embulk.output.bigquery_java.converter;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.exception.BigqueryNotSupportedTypeException;
import org.embulk.output.bigquery_java.exception.BigqueryTypeCastException;

// A double column, as the ruby plugin's double_converter writes it.
public class BigqueryDoubleConverter {
  public static void convertAndSet(
      ObjectNode node, String name, double src, BigqueryColumnOptionType bigqueryColumnOptionType) {
    switch (bigqueryColumnOptionType) {
      case INTEGER:
        // val.to_i: the fraction dropped, of any size. ruby raises on a NaN and an infinity.
        if (!isFinite(src)) {
          throw new BigqueryTypeCastException(
              String.format("%s cannot be converted to INTEGER", src));
        }
        node.set(name, BigqueryStringConverter.integerNode(RubyNumber.integer(src)));
        break;
      case FLOAT:
      case TIMESTAMP:
        // The value as it is, which ruby fails to write when it is no JSON
        // (JSON::GeneratorError): written here, it would be a bare `NaN` in the file.
        if (!isFinite(src)) {
          throw new BigqueryTypeCastException(String.format("%s is not allowed in JSON", src));
        }
        node.put(name, src);
        break;
      case STRING:
        // val.to_s, which has a text for a NaN and an infinity too.
        node.put(name, RubyNumber.text(src));
        break;
      default:
        throw new BigqueryNotSupportedTypeException("Invalid data convert for double");
    }
  }

  private static boolean isFinite(double value) {
    return !Double.isNaN(value) && !Double.isInfinite(value);
  }
}
