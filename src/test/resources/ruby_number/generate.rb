# The expected values of expected.tsv's cases on the ruby plugin's own runtime, embulk 0.9's JRuby 9.1
# (Ruby 2.3). A line is "kind<TAB>text<TAB>expected":
#
#   integer            Integer(text), the text as a String
#   float              Float(text), the text as a String
#   float_to_integer   Integer(value), the text read as a Float (a number in a RECORD's JSON)
#   integer_to_float   Float(value), the text read as an Integer (a number in a RECORD's JSON)
#   decimal            BigDecimal(text).round(9, BigDecimal::ROUND_CEILING), the text as a String
#   float_to_decimal   the same of value.to_s, the text read as a Float (a number in a RECORD's JSON)
#   float_to_s         value.to_s as it is, the text read as a Float (a double column written as a STRING)
#
# The expected value is the result's to_s (see float_text for a Float, and to_s("F") for a BigDecimal),
# or ERR where ruby raises. In the text, \t \n \v \f \r \0 \s
# and \\ stand for a tab, a newline, a vertical tab, a form feed, a carriage return, a NUL, a space and
# a backslash, and \u{...} for that code point. To add a case, add a line with any third column and
# regenerate the file in place:
#
#   cd src/test/resources/ruby_number
#   java -cp ~/.embulk/bin/embulk-0.9.25.jar org.jruby.Main generate.rb expected.tsv > new.tsv \
#     && mv new.tsv expected.tsv
#
# The jar has to be an embulk 0.9 one: a later embulk has no JRuby in it.

require "bigdecimal"

ESCAPES = { "t" => "\t", "n" => "\n", "v" => "\v", "f" => "\f", "r" => "\r", "0" => "\0", "s" => " ", "\\" => "\\" }

def unescape(text)
  text.gsub(/\\u\{(\h+)\}|\\(.)/) { $1 ? [$1.hex].pack("U") : ESCAPES.fetch($2) }
end

# JRuby 9.1's Float#to_s keeps 15 digits of a Float from 1e19 to 1e20, which is another Float:
# every digit then.
def float_text(float)
  text = float.to_s
  float.finite? && Float(text) != float ? "%.17g" % float : text
end

def decimal_text(decimal)
  decimal.round(9, BigDecimal::ROUND_CEILING).to_s("F")
end

ARGF.set_encoding("UTF-8")

ARGF.each_line do |line|
  kind, text, = line.chomp.split("\t", 3)
  result =
    begin
      value = unescape(text)
      case kind
      when "integer" then Integer(value).to_s
      when "float" then float_text(Float(value))
      when "float_to_integer" then Integer(Float(value)).to_s
      when "integer_to_float" then float_text(Float(Integer(value)))
      when "decimal" then decimal_text(BigDecimal(value))
      when "float_to_decimal" then decimal_text(BigDecimal(Float(value).to_s))
      when "float_to_s" then Float(value).to_s
      else raise "unknown kind #{kind}"
      end
    rescue StandardError, Java::JavaLang::Throwable
      "ERR"
    end
  puts [kind, text, result].join("\t")
end
