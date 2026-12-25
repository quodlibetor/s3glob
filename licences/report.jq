# cargo-about's JSON to the text of THIRD-PARTY-LICENSES.txt. No versions, so that
# an upgrade changes the file only if it changes what the file has to say.

def rule: "=" * 80;
def words: gsub("\\s+"; " ") | ltrimstr(" ") | rtrimstr(" ");

(
  "Third-party licenses of \($program)",
  rule,
  "",
  ($notes | rtrimstr("\n")),
  "",
  rule,
  "The packages, from https://crates.io/crates/<name>, where their source is, and the",
  "license each is offered under. The license it is used under follows.",
  "",
  ([.crates[] | "  \(.package.name): \(.license)"] | unique[]),
  (
    # One for each text: a file with several licences comes once for each of them.
    [.licenses[] | {id, text, own: (.source_path != null), crates: [.used_by[].crate]}]
    | group_by([.own, (.text | words)])
    | map({
        ids: (map(.id) | unique | join(", ")),
        text: (map(.text) | min),
        own: .[0].own,
        crates: (map(.crates[]) | unique_by(.name))
      })
    | sort_by(.ids, .crates[0].name, (.text | words))[]
    | "",
      rule,
      .ids,
      "",
      if .own then
        "Used by: \(.crates | map(.name) | join(", "))"
      else
        "The standard text, for packages that come without one that names its owner:",
        (.crates[]
          | (.authors | map(sub(" *<[^>]*>$"; "")) | join(", ")) as $authors
          | "  \(.name), by \(if $authors == "" then "the authors of \(.repository // .name)" else $authors end)")
      end,
      "",
      (.text | gsub("\r"; "") | gsub("[ \t]+\n"; "\n") | sub("^\\n+"; "") | sub("\\s+$"; ""))
  )
)
