// ACM SIGOPS-style conference layout in Typst.
// Geometry follows the ACM Primary Article Template (sigconf): US Letter,
// 7.5in x 10in text block, two 3.33in columns, 0.33in gutter,
// Libertinus Serif (a Times-metric substitute) at 9pt on 11pt leading.

#let acm-conf(
  body,
  title: none,
  authors: (),
  abstract: none,
  keywords: (),
  submission: false,
) = {
  set document(title: title)
  set page(
    paper: "us-letter",
    margin: (x: 0.75in, top: 0.75in, bottom: 1.0in),
    columns: 2,
    numbering: "1",
  )
  set text(font: ("Libertinus Serif", "DejaVu Serif"), size: 9pt, lang: "en")
  set par(justify: true, leading: 0.6em)
  set heading(numbering: "1.")

  // title block spanning both columns
  place(top + center, scope: "parent", float: true, clearance: 8pt)[
    #set par(justify: false)
    #align(center)[#text(size: 17pt, weight: "bold")[#title]]
    #v(10pt)
    #for a in authors {
      align(center)[
        #text(size: 10pt, weight: "bold")[#a.name] \
        #text(size: 9pt)[#a.affiliation] \
        #text(size: 8.5pt)[#a.email]
      ]
      v(6pt)
    }
    #if submission {
      align(center)[#text(size: 8pt, style: "italic")[Under review. Confidential draft.]]
    }
  ]

  // abstract
  align(center)[#text(size: 10.5pt, weight: "bold")[Abstract]]
  block(width: 100%, inset: (x: 12pt, y: 2pt))[
    #set text(size: 9pt)
    #abstract
  ]
  v(4pt)
  if keywords.len() > 0 {
    block(width: 100%, inset: (x: 12pt))[
      #text(size: 9pt)[*KEYWORDS:* #keywords.join(", ")]
    ]
  }
  body
}

// Figures and tables are *not* floated: in a two-column layout a float that does
// not fit leaves a half-empty column behind it, and the result still reads fine
// inline.  `placement: none` keeps the source order the reader sees.
#let fig(body, caption: none) = figure(
  body, caption: caption, supplement: [Fig.], gap: 6pt, numbering: "1",
  placement: none,
)

#let tbl(body, caption: none) = figure(
  body, caption: caption, supplement: [Table], gap: 6pt, numbering: "1",
  placement: none,
)

#let hdr(..cells) = cells.pos().map(c => text(weight: "bold", size: 8pt)[#c])
#let cell(..cells) = cells.pos().map(c => text(size: 8pt)[#c])
