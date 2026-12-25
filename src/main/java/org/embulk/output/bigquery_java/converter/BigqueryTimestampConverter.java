package org.embulk.output.bigquery_java.converter;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.time.ZoneOffset;
import org.embulk.output.bigquery_java.config.BigqueryColumnOption;
import org.embulk.output.bigquery_java.config.BigqueryColumnOptionType;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParser;
import org.embulk.output.bigquery_java.converter.time.RubyCompatibleTimeParserFactory;
import org.embulk.output.bigquery_java.exception.BigqueryNotSupportedTypeException;

public class BigqueryTimestampConverter {

  @SuppressWarnings("deprecation") // The use of org.embulk.spi.time.Timestamp
  public static void convertAndSet(
      ObjectNode node,
      String name,
      org.embulk.spi.time.Timestamp src,
      BigqueryColumnOptionType bigqueryColumnOptionType,
      BigqueryColumnOption columnOption,
      RubyCompatibleTimeParserFactory timeParserFactory) {
    switch (bigqueryColumnOptionType) {
      case INTEGER:
        node.put(name, src.getEpochSecond());
        break;
      case FLOAT:
        node.put(
            name,
            BigDecimal.valueOf(src.getEpochSecond())
                .add(BigDecimal.valueOf(src.getNano(), 9))
                .doubleValue());
        break;
      case TIMESTAMP:
        if (src == null) {
          node.putNull(name);
        } else {
          // val.strftime("%Y-%m-%d %H:%M:%S.%6N %:z"): a TIMESTAMP is written at UTC, as embulk
          // gives it.
          node.put(
              name,
              RubyCompatibleTimeParser.formatTimestamp(src.getInstant().atOffset(ZoneOffset.UTC)));
        }
        break;
      case STRING:
      case DATETIME:
      case DATE:
        // val.localtime(zone_offset).strftime(format), with the pattern the type decides (see
        // the writer): the column's `timezone` as the offset it gives this run (ruby's
        // zone_offset, see RubyCompatibleTimeParser), not the zone's rules at the value's time,
        // and not embulk's own zone table.
        if (src == null) {
          node.putNull(name);
        } else {
          node.put(
              name,
              timeParserFactory
                  .writerFor(columnOption, bigqueryColumnOptionType)
                  .format(src.getInstant()));
        }
        break;
      default:
        throw new BigqueryNotSupportedTypeException("Invalid data convert for timestamp");
    }
  }
}
