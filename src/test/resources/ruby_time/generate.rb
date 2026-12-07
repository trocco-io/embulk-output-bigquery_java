# The expected values of expected.tsv's cases on the ruby plugin's own runtime, embulk 0.9's JRuby 9.1
# (Ruby 2.3). A line is "parse<TAB>text<TAB><TAB>expected" (Time.parse) or "strptime<TAB>text<TAB>format<TAB>
# expected" (Time.strptime), the expected value being the time as "%Y-%m-%d %H:%M:%S.%6N %:z", or ERR
# where ruby raises. To add a case, add a line with any fourth column and regenerate the file in place:
#
#   cd src/test/resources/ruby_time
#   java -Duser.timezone=Asia/Tokyo -cp ~/.embulk/bin/embulk-0.9.25.jar org.jruby.Main generate.rb expected.tsv \
#     > new.tsv && mv new.tsv expected.tsv
#
# The jar has to be an embulk 0.9 one: a later embulk has no JRuby in it.
#
# The current time is 2020-05-01T00:00:00Z and the local zone Asia/Tokyo, as TestRubyTimePort has them.
require 'time'

NOW = Time.utc(2020, 5, 1, 0, 0, 0)
FORMAT = "%Y-%m-%d %H:%M:%S.%6N %:z"

# The cases have text outside ASCII, whatever the locale says.
ARGF.set_encoding("UTF-8")

ARGF.each_line do |line|
  kind, text, format = line.chomp.split("\t", 4)
  result =
    begin
      t = kind == "parse" ? Time.parse(text, NOW) : Time.strptime(text, format.sub(/\Aruby:/, ""), NOW)
      t.strftime(FORMAT)
    rescue StandardError, Java::JavaLang::Throwable
      "ERR"
    end
  puts [kind, text, format, result].join("\t")
end
