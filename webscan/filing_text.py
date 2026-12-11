"""
webscan/filing_text.py

What a filing says, in a line, for its News Room headline: the SEC source opens each
new small-cap 6-K (``newsroom_sec_read_forms``) and adds this, so "Form 6-K · Autozi
Internet Technology (Global) Ltd" reads "... · Entry into Material Definitive
Agreements and Completion of Acquisition" (the user, 2026-12-10, on AZI's 6-K, which
had no press release: "how come momoscanner didn't get this").

A 6-K is the SEC's cover page and then either the news itself, under a heading, or a
line pointing at a press release filed as Exhibit 99.1. What's taken, in order:

  1. a press release the filing names ("issued a press release titled “...”")
  2. the title of its Exhibit 99 press release
  3. the first heading after the cover page (a line, not a sentence)
  4. its first sentence, the dateline and the legal asides ((the “Company”)) cut

Everything works on the documents' text blocks (paragraphs and table cells, with the
&nbsp; spacer paragraphs kept as blank lines), so it doesn't depend on which filing
agent made the HTML. Nothing here touches the network: the caller passes ``read``.
"""

from __future__ import annotations

import html
import re
from typing import Callable, Optional
from urllib.parse import urljoin

SEC = "https://www.sec.gov"
_SPACE = "\x00"          # stands in for &nbsp; until a block is known to be only that

_BLOCK = re.compile(r"(?i)<(?:br|hr)\b[^>]*>|</(?:p|div|tr|td|th|h[1-6]|li|table|center|blockquote)\s*>"
                    r"|<(?:p|div|tr|table|h[1-6]|li)\b[^>]*>")
_DROP = re.compile(r"(?is)<(script|style|title|head)\b.*?</\1\s*>|<!--.*?-->")
_TAG = re.compile(r"<[^>]*>")

# The cover page ends at its check-mark lines: "Form 20-F ☒ Form 40-F ☐", "Rule 101(b)(7)", "Yes ☐ No ☒".
_COVER_END = re.compile(r"Form\s*20-F.{0,40}Form\s*40-F|Rule\s*101\s*\(b\)|12g3-2\s*\(b\)|check\s+mark"
                        r"|^\s*Yes\b[\s☐☒■□xX_]*No\b", re.I)
_MONTH = r"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?"
_DATE = re.compile(rf"^(?:{_MONTH}\s+\d{{1,2}},?\s+\d{{4}}|\d{{1,2}}\s+{_MONTH}\s+\d{{4}}|\d{{4}}-\d{{2}}-\d{{2}})$")
_SKIP = re.compile(
    r"^(?:contents|table of contents|explanatory note|information contained in (?:this|the) .{0,40}"
    r"|other events?|other information|press release|news release|media release|for immediate release"
    r"|announcement|exhibit\s+99(?:\.\d+)?|exhibit\s+(?:no\.?|number)|exhibit|description"
    r"|united states|securities and exchange commission|washington,?\s*d\.?\s*c\.?.*|form\s+6-k(?:/a)?"
    r"|report of foreign (?:private )?issuer.*|pursuant to rule.*|(?:under|of) the securities exchange act of 1934"
    r"|for the month of.*|commission file (?:number|no\.?).*|\(.*(?:registrant|executive office|exact name).*\)"
    r"|page \d+(?: of \d+)?|-?\s*\d{1,3}\s*-?)[:.]?$", re.I)
_STOP = re.compile(
    r"^(?:signatures?|exhibit index|index to exhibits|exhibits? list|exhibits|incorporation by reference"
    r"|about\s[^:]{1,80}|forward[- ]looking statements?.{0,40}|safe harbor.{0,40}|cautionary (?:note|statement).{0,40}"
    r"|contacts?|investor (?:relations|contacts?).{0,30}|media contacts?.{0,30})[:.]?$", re.I)
_EXHIBIT_ROW = re.compile(r"^\d{1,2}\.\d{1,2}\*?(?:\s|$)")
_LISTING_LINE = re.compile(r"^\(?(?:NASDAQ|NYSE[A-Za-z ]*|OTC[A-Za-z]*|TSXV?|CSE)\s*:\s*[A-Z][A-Z0-9.\-]{0,6}\)?$", re.I)
_CONTACT = re.compile(r"^(?:tel|phone|fax|e-?mail|website)\b|https?://|www\.|@\w", re.I)
_ADDRESS = re.compile(r"\d.*\b(?:street|st\.|road|rd\.|avenue|ave\.|suite|floor|boulevard|blvd\.?)\b", re.I)
# "This Form 6-K ... is furnished", "a copy of the press release is attached hereto as Exhibit 99.1"
_POINTER = re.compile(r"\bExhibits?\s+99|\b(?:attached|furnished|filed|enclosed|included)\s+(?:herewith|hereto|as)\b"
                      r"|\bfollowing (?:exhibits?|documents?)\b", re.I)

_TITLED = re.compile(r"(?:press release|news release|announcement|release)[^“\"]{0,60}?"
                     r"\b(?:titled|entitled|headlined|captioned)\s*:?\s*(?:“([^”]{12,300})”|\"([^\"]{12,300})\")",
                     re.I | re.S)
# "TEL AVIV, Israel, Dec. 08, 2026 (GLOBE NEWSWIRE) -- ", "Tel Aviv – December 9, 2026 — "
_DATELINE = re.compile(rf"^[^.“\"]{{0,80}}?\b{_MONTH}\s+\d{{1,2}},?\s+\d{{4}}\s*(?:\([^)]{{2,40}}\)|/[^/]{{2,40}}/)?"
                       r"\s*(?:--|–|—|-|:)\s*")
_ON_DATE = re.compile(rf"^On\s+(?:or about\s+)?{_MONTH}\s+\d{{1,2}},\s+\d{{4}},?\s*")
# (the “Company”), (“PRF” or the “Company”), (each, a “Note”)
_DEFINED = re.compile(r"\s*\([^()“”\"]{0,30}?[“\"][^”\"]{1,50}[”\"](?:[^()“”\"]{0,20}[“\"][^”\"]{1,50}[”\"])*"
                      r"[^()“”\"]{0,10}\)")
_LISTING = re.compile(r"\s*\((?:NASDAQ|NYSE[A-Za-z ]*|OTC[A-Za-z ]*|TSXV?|TSX-V|CSE|ASX|AIM|LSE|Cboe[^:)]*"
                      r"|Nasdaq [A-Za-z ]+)\s*:\s*[A-Z][A-Z0-9.\-]{0,6}(?:\s*[;,]\s*[^)]{0,40})?\)", re.I)
_ABBREVIATIONS = {"inc", "ltd", "co", "corp", "no", "nos", "mr", "ms", "mrs", "dr", "st", "jr", "sr", "u.s",
                  "u.k", "s.a", "n.v", "l.p", "b.v", "a.g", "s.p.a", "vs", "approx", "e.g", "i.e", "pte", "bhd",
                  "jan", "feb", "mar", "apr", "jun", "jul", "aug", "sep", "sept", "oct", "nov", "dec"}

HEADING_MAX = 200
SENTENCE_MAX = 180


# -- documents ---------------------------------------------------------------------------

def blocks(doc: str) -> list[str]:
    """A document's text, one block (paragraph, table cell, line break) per line. A
    spacer paragraph (only &nbsp;) is a blank line, at most one in a row; a gap between
    tags is nothing. EDGAR's SGML header (<TYPE>6-K, <SEQUENCE>1, ...) is cut."""
    if not doc:
        return []
    if re.search(r"(?i)<TYPE>", doc[:3000]):
        doc = re.sub(r"(?is)^.*?<TEXT>", "", doc, count=1)
    if not re.search(r"(?i)<(?:p|div|br|td|tr|table|font|b|html|body)\b", doc):
        return _plain_blocks(doc)
    doc = _DROP.sub(" ", doc)
    doc = re.sub(r"(?i)&nbsp;|&#160;|&#xa0;|\xa0", _SPACE, doc)
    doc = _TAG.sub("", _BLOCK.sub("\n", re.sub(r"\s+", " ", doc)))
    out: list[str] = []
    for seg in doc.split("\n"):
        if not seg.strip():
            continue                     # between tags: not a paragraph at all
        text = re.sub(r"\s+", " ", html.unescape(seg.replace(_SPACE, " "))).strip()
        if text:
            out.append(text)
        elif out and out[-1]:
            out.append("")
    return out


def _plain_blocks(doc: str) -> list[str]:
    out: list[str] = []
    for para in re.split(r"\n\s*\n", doc.replace("\r", "")):
        text = re.sub(r"\s+", " ", para).strip()
        if text:
            if out:
                out.append("")
            out.append(text)
    return out


def documents(index_html: str, base: str = SEC) -> list[dict]:
    """The filing index page's documents, in order: {seq, desc, url, type}. An inline
    XBRL document's /ix?doc= viewer link is taken back to the document itself."""
    table = (re.search(r'(?is)<table[^>]*summary="Document Format Files"[^>]*>(.*?)</table>', index_html or "")
             or re.search(r'(?is)<table[^>]*class="tableFile"[^>]*>(.*?)</table>', index_html or ""))
    out = []
    for row in re.findall(r"(?is)<tr\b[^>]*>(.*?)</tr>", table.group(1) if table else ""):
        cells = re.findall(r"(?is)<td\b[^>]*>(.*?)</td>", row)
        if len(cells) < 4:
            continue
        href = re.search(r'(?is)<a\b[^>]*href="([^"]+)"', cells[2])
        if not href:
            continue
        url = re.sub(r"^(?:https?://www\.sec\.gov)?/ix\?doc=", "", html.unescape(href.group(1)).strip())
        out.append({"seq": _cell(cells[0]), "desc": _cell(cells[1]), "url": urljoin(base + "/", url),
                    "type": _cell(cells[3]).upper()})
    return out


def _cell(text: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(_TAG.sub(" ", text))).strip()


def _readable(doc: dict) -> bool:
    return bool(re.search(r"\.(?:htm|html|txt)$", doc["url"], re.I))


def main_document(docs: list[dict], form: str) -> Optional[dict]:
    """The filing itself: the document typed as the form (6-K, 6-K/A), else the first."""
    form = form.strip().upper()
    readable = [d for d in docs if _readable(d) and d["type"]]      # not the complete submission file
    return next((d for d in readable if d["type"] == form), None) or next(
        (d for d in readable if not d["type"].startswith("EX-")), None)


def press_release(docs: list[dict]) -> Optional[dict]:
    return next((d for d in docs if d["type"].startswith("EX-99") and _readable(d)), None)


# -- what it says ------------------------------------------------------------------------

def gist(docs: list[dict], form: str, company: str, read: Callable[[str], str]) -> str:
    """What the filing says (see the module docstring), "" when nothing is found.
    *read* fetches a document's text by URL; it's called once or twice."""
    main = main_document(docs, form)
    lines = blocks(read(main["url"])) if main else []
    titled = named_release(lines)
    if titled:
        return titled
    exhibit = press_release(docs)
    if exhibit:
        said = first_words(blocks(read(exhibit["url"])), company)
        if said:
            return said
    return first_words(lines, company)


def named_release(lines: list[str]) -> str:
    m = _TITLED.search(" ".join(lines))
    return _finish(m.group(1) or m.group(2), HEADING_MAX) if m else ""


def after_cover(lines: list[str]) -> list[str]:
    """The lines after the cover page's check-mark lines (all of them when there are none)."""
    end, seen = 0, 0
    for i, line in enumerate(lines):
        if not line:
            continue
        seen += 1
        if seen > 60 or re.match(r"(?i)^signatures?$", line):
            break
        if _COVER_END.search(line):
            end = i + 1
    return lines[end:]


def first_words(lines: list[str], company: str = "") -> str:
    """The first heading after the cover (with the line or two that finish it), or else
    the first sentence; up to "Signatures", "Exhibit Index", "About ...", and the like."""
    body = after_cover(lines)
    for i, line in enumerate(body):
        if _STOP.match(line):
            break
        if skipped(line, company) or _POINTER.search(line):
            continue
        if heading_like(line):
            return _finish(_heading(body, i, company), HEADING_MAX)
        return _finish(sentence(line), SENTENCE_MAX)
    return ""


def skipped(line: str, company: str = "") -> bool:
    """Blank lines, captions ("Exhibit 99.1", "Press Release", "Other Events"), the
    cover's leftovers, page numbers, dates, the company's own name, contact lines and
    rows of an exhibit list."""
    if len(line) < 4 or _SKIP.match(line) or _DATE.match(line) or _LISTING_LINE.match(line):
        return True
    if _EXHIBIT_ROW.match(line) or _CONTACT.search(line) or (len(line) < 80 and _ADDRESS.search(line)):
        return True
    name = _name_key(company)
    return bool(name) and _name_key(line) == name


def _name_key(name: str) -> str:
    name = re.sub(r"(?i)\b(?:limited|ltd|incorporated|inc|corporation|corp|company|co|plc|holdings?|group"
                  r"|n\.?v|s\.?a|l\.?p|the)\b\.?", " ", name or "")
    return re.sub(r"[^a-z0-9]+", "", name.lower())


def heading_like(line: str) -> bool:
    """A title or heading rather than a sentence: short, and not ending like one."""
    if not 8 <= len(line) <= 220 or len(line.split()) < 2:
        return False
    if re.search(r"[.;:,]$", line) and not re.search(r"(?i)\b(?:Inc|Ltd|Corp|Co|N\.V|S\.A|plc|L\.P|Pte)\.$", line):
        return False
    end = _sentence_end(line)
    return end is None or end >= len(line) - 1


def _heading(lines: list[str], i: int, company: str) -> str:
    """A title broken over two or three blocks is read whole ("... Clinical Trial of
    OcuRing™-K" / "Following IRB Approval"); a blank line ends it, and so does a
    subtitle that would take it past 150 characters."""
    text = lines[i]
    for nxt in lines[i + 1:i + 3]:
        if (not nxt or not heading_like(nxt) or skipped(nxt, company) or _STOP.match(nxt)
                or len(text) + 1 + len(nxt) > 150):
            break
        text += " " + nxt
    return text


def sentence(text: str) -> str:
    """The first sentence, without the dateline, an opening "On December 9, 2026,",
    defined terms ((the “Company”)) or listings ((Nasdaq: ACME))."""
    text = _DATELINE.sub("", text, count=1)
    text = _ON_DATE.sub("", text, count=1)
    text = _LISTING.sub("", _DEFINED.sub("", text))
    text = re.sub(r"\s+([,.;:])", r"\1", re.sub(r"\s+", " ", text)).strip()
    text = text[:1].upper() + text[1:]
    end = _sentence_end(text)
    return text if end is None else text[:end + 1]


def _sentence_end(text: str) -> Optional[int]:
    """Where the first sentence's full stop is: one followed by a capital, not after
    an abbreviation (Inc., Ltd., U.S.) or an initial."""
    for m in re.finditer(r"[.!?](?=\s+[A-Z“\"(])", text):
        word = re.search(r"([A-Za-z.]+)$", text[:m.start()])
        w = word.group(1).lower().strip(".") if word else ""
        if w in _ABBREVIATIONS or len(w) == 1:
            continue
        return m.start()
    return None


def _finish(text: str, limit: int) -> str:
    """Spaces single, no closing period, and cut at a word to *limit* with "…"."""
    text = re.sub(r"\s+", " ", text).strip().rstrip(" .,;:")
    if len(text) <= limit:
        return text
    cut = text[:limit - 1]
    if " " in cut[limit // 2:]:
        cut = cut[:cut.rfind(" ")]
    return cut.rstrip(" ,;:-–—") + "…"
