"""What a filing says (webscan/filing_text.py), and the SEC source opening small-cap
6-Ks for it (webscan/newsroom.py Edgar). AZI's 6-K is the real document; the others
are filings from 2026-12-08/09, cut down but in their filing agents' own markup."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from webscan import filing_text as ft
from webscan import newsroom as nr

HERE = Path(__file__).parent
AZI = "Autozi Internet Technology (Global) Ltd."

_P = '<p style="font: 10pt Times New Roman, Times, Serif; margin: 0pt 0; text-align: {a}">{t}</p>\n'


def _p(text: str, align: str = "justify") -> str:
    return _P.format(a=align, t=text)


SPACER = _p("&nbsp;")


def _cover(name: str) -> str:
    """A 6-K cover page as EdgarAgents files it, after EDGAR's SGML header."""
    return ("<DOCUMENT>\n<TYPE>6-K\n<SEQUENCE>1\n<FILENAME>x-6k.htm\n<DESCRIPTION>REPORT OF FOREIGN PRIVATE ISSUER\n"
            "<TEXT>\n<html><head><title></title></head><body>\n"
            + _p("<b>UNITED STATES</b>", "center") + _p("<b>SECURITIES AND EXCHANGE COMMISSION</b>", "center")
            + _p("<b>Washington, D.C. 20549</b>", "center") + SPACER + _p("<b>Form 6-K</b>", "center") + SPACER
            + _p("Report of Foreign Private Issuer", "center") + _p("Pursuant to Rule 13a-16 or 15d-16", "center")
            + _p("For the month of December 2026", "center") + _p("Commission File Number: 001-38041", "center")
            + SPACER + _p(f"<b><u>{name}</u></b>", "center")
            + _p("(Translation of registrant’s name into English)", "center")
            + _p("Indicate by check mark whether the registrant files or will file annual reports under cover of "
                 "Form 20-F or Form 40-F:")
            + _p("Form 20-F ☒&nbsp;&nbsp;&nbsp;&nbsp; Form 40-F ☐", "center") + SPACER)


_SIGNATURES = (_p("<b>SIGNATURES</b>", "center") + _p("Pursuant to the requirements of the Securities Exchange Act "
               "of 1934, the registrant has duly caused this report to be signed.") + "</body></html>\n</TEXT>\n")

SCISPARC_6K = (_cover("SCISPARC LTD.") + _p("<b><u>CONTENTS</u></b>", "center") + SPACER
               + _p("On December 8, 2026, SciSparc Ltd. (the “Company”) issued a press release titled “SciSparc: "
                    "Subsidiary NeuroThera Labs\nGranted Canadian Patent for Novel Approach to Traumatic Brain Injury "
                    "Using Cannabinoid-Based Compositions.” A copy of this press\nrelease is furnished herewith as "
                    "Exhibit 99.1 to this Report of Foreign Private Issuer on Form 6-K.")
               + SPACER + _p("<b><u>EXHIBIT INDEX</u></b>", "center") + _SIGNATURES)

HELPORT_6K = (_cover("Helport AI Limited")
              + _p("<b>Helport AI Limited Announces Share Consolidation</b>", "center") + SPACER
              + _p("Helport AI Limited, a British Virgin Islands business\ncompany with limited liability (the "
                   "“Company”), today announced that it will implement a 1-for-20 share consolidation of its\n"
                   "ordinary shares (the “Share Consolidation”). The Company’s ordinary shares are expected to begin "
                   "trading on a post-consolidation basis on December 11, 2026.")
              + SPACER + _p("<b>Incorporation by Reference</b>") + _SIGNATURES)

POINTER_6K = (_cover("PRF TECHNOLOGIES LTD.") + _p("<b>CONTENTS</b>", "center")
              + _p("This report on Form 6-K consists of the following exhibit, which is furnished herewith:")
              + _p("Exhibit 99.1 Press release dated December 9, 2026.") + _SIGNATURES)

PLAIN_6K = (_cover("ACME HOLDINGS LTD") + _p("On December 9, 2026, Acme Holdings Ltd (the “Company”) entered "
            "into a securities purchase agreement (the “Purchase Agreement”) with certain institutional investors "
            "for the sale of 2,000,000 ordinary shares at US$1.00 per share. The closing is expected on December 11.")
            + _SIGNATURES)

PRF_EX99 = ('<!-- Created by Z-K Global https://www.z-k.biz/ -->\n<p style="margin: 0"></p>\n'
            '<p style="text-align: right; margin: 0"><b><u>Exhibit 99.1</u></b></p>\n<p style="margin: 0">&nbsp;</p>\n'
            '<p style="text-align: center; margin-top: 0; margin-bottom: 0">&nbsp;<img src="image_002.jpg" alt=""></p>\n'
            + _p("", "center") + SPACER
            + _p('<font style="font-size: 12pt"><b>PRF Technologies’\nLayerBio Enrolls First Patients in Phase 2 '
                 'Clinical Trial of OcuRing™-K</b></font>', "center")
            + _p('<font style="font-size: 12pt"><b>Following IRB\nApproval</b></font>', "center") + SPACER
            + _p("<b><i>Novel sustained-release ketorolac implant\nis designed to replace weeks of post-operative "
                 "NSAID eye</i></b>", "center")
            + _p("<b><i>drops with a single application during cataract surgery</i></b>", "center") + SPACER
            + _p("<b>Tel Aviv – December 9, 2026 — </b>PRF\nTechnologies Ltd. (Nasdaq: PRFX) (“PRF” or the "
                 "“Company”) today announced that its majority-owned subsidiary has enrolled the first patients."))

JIADE_EX99 = ('<p style="margin: 0"><font style="font-size: 10pt">&nbsp;</font></p>\n'
              '<p style="text-align: right; margin: 0"><b>Exhibit 99.1</b><font style="font-size: 10pt">&nbsp;</font></p>\n'
              '<p style="margin: 0"><font style="font-size: 10pt"><img src="logo.jpg" alt="">&nbsp;</font></p>\n'
              '<p style="font: 18pt Times New Roman; margin: 0pt 0"><font style="font-size: 10pt">&nbsp;</font></p>\n'
              '<p style="font: 18pt Times New Roman; margin: 0pt 0"><font style="font-size: 10pt">JIADE LIMITED\n'
              'Announces 1-for-20 Share Consolidation</font></p>\n'
              '<p style="font: 18pt Times New Roman; margin: 0pt 0"><font style="font-size: 10pt">&nbsp;</font></p>\n'
              + _p('<font style="font-size: 10pt">CHENGDU,\nChina, December 8, 2026 (GLOBE NEWSWIRE) -- JIADE LIMITED '
                   '(Nasdaq: JDZG) (the "Company") today announced a share consolidation.</font>'))

QTREX_EX99 = ('<p style="text-align: right; margin: 0"><b>Exhibit 99.1</b></p>\n'
              '<p style="margin: 0; text-align: right">&nbsp;</p>\n'
              + _p("<b>QTREX Enters Japan Quantum Market Through Commercial\nCollaboration with AmTechs "
                   "Corporation</b>", "center")
              + _p("<i>&nbsp;</i>", "center")
              + _p("<i>Specialized Tokyo RF and Cryogenic Distributor\nUnlocks Access to Direct Government Tender</i>",
                   "center")
              + SPACER + _p("Ness Ziona, Israel, December 9, 2026 – QTREX Quantum Ltd. (Nasdaq:\nQTEX) today announced "
                            "a commercial collaboration."))

INDEX = """<div id="formName"><strong>Form 6-K</strong> - Report of foreign issuer</div>
<table class="tableFile" summary="Document Format Files">
 <tr><th scope="col">Seq</th><th scope="col">Description</th><th scope="col">Document</th><th scope="col">Type</th>
  <th scope="col">Size</th></tr>
 <tr><td scope="row">1</td><td scope="row">6-K</td>
  <td scope="row"><a href="/Archives/edgar/data/1801834/000117891326005608/zk2636599.htm">zk2636599.htm</a></td>
  <td scope="row">6-K</td><td scope="row">10722</td></tr>
 <tr class="evenRow"><td scope="row">2</td><td scope="row">EXHIBIT 99.1</td>
  <td scope="row"><a href="/ix?doc=/Archives/edgar/data/1801834/000117891326005608/exhibit_99-1.htm">exhibit_99-1.htm</a>
  &nbsp;&nbsp;<span class="label">iXBRL</span></td><td scope="row">EX-99.1</td><td scope="row">17175</td></tr>
 <tr><td scope="row">3</td><td scope="row">GRAPHIC</td>
  <td scope="row"><a href="/Archives/edgar/data/1801834/000117891326005608/image_002.jpg">image_002.jpg</a></td>
  <td scope="row">GRAPHIC</td><td scope="row">7012</td></tr>
 <tr class="evenRow"><td scope="row">&nbsp;</td><td scope="row">Complete submission text file</td>
  <td scope="row"><a href="/Archives/edgar/data/1801834/000117891326005608/0001178913-26-005608.txt">0001178913-26-005608.txt</a></td>
  <td scope="row">&nbsp;</td><td scope="row">38864</td></tr>
</table>
<table class="tableFile" summary="Data Files"><tr><td>1</td><td>x</td><td><a href="/x.xml">x.xml</a></td><td>EX-101.INS</td></tr></table>
"""
BASE = "https://www.sec.gov/Archives/edgar/data/1801834/000117891326005608/"


# -- documents ---------------------------------------------------------------------------

def test_blocks_keep_spacer_paragraphs_as_one_blank_and_cut_the_sgml_header():
    lines = ft.blocks("<DOCUMENT>\n<TYPE>EX-99.1\n<SEQUENCE>2\n<DESCRIPTION>PRESS RELEASE\n<TEXT>\n"
                      "<script>x = 1</script><p>Title\none</p>\n<p>Title two</p>\n<p>&nbsp;</p><p><b>&nbsp;</b></p>"
                      "<p></p><p>Body &amp; more</p></TEXT>")
    assert lines == ["Title one", "Title two", "", "Body & more"]


def test_the_index_page_lists_the_documents_with_their_types():
    docs = ft.documents(INDEX)
    assert [(d["type"], d["url"]) for d in docs] == [
        ("6-K", BASE + "zk2636599.htm"), ("EX-99.1", BASE + "exhibit_99-1.htm"),
        ("GRAPHIC", BASE + "image_002.jpg"), ("", BASE + "0001178913-26-005608.txt")]
    assert ft.main_document(docs, "6-K")["url"] == BASE + "zk2636599.htm"
    assert ft.press_release(docs)["url"] == BASE + "exhibit_99-1.htm"


# -- what it says ------------------------------------------------------------------------

def test_azis_6k_says_its_heading():
    # The 6-K behind "Autozi Acquires Final 20% of Autozi Chifu for US$15M" (Stock Titan's own words)
    doc = (HERE / "sec_filings" / "azi_6k_2026-12-10.htm").read_text(encoding="utf-8")
    assert ft.first_words(ft.blocks(doc), AZI) == "Entry into Material Definitive Agreements and Completion of Acquisition"


def test_a_6k_naming_its_press_release_says_the_title():
    assert ft.named_release(ft.blocks(SCISPARC_6K)) == (
        "SciSparc: Subsidiary NeuroThera Labs Granted Canadian Patent for Novel Approach to Traumatic Brain "
        "Injury Using Cannabinoid-Based Compositions")


def test_a_6k_that_is_the_news_says_its_heading():
    assert ft.first_words(ft.blocks(HELPORT_6K), "Helport AI Ltd") == "Helport AI Limited Announces Share Consolidation"


def test_a_6k_without_a_heading_says_its_first_sentence_without_the_legal_asides():
    assert ft.first_words(ft.blocks(PLAIN_6K), "ACME HOLDINGS LTD") == (
        "Acme Holdings Ltd entered into a securities purchase agreement with certain institutional investors for "
        "the sale of 2,000,000 ordinary shares at US$1.00 per share")


def test_a_press_release_exhibit_says_its_title_whole():
    assert ft.first_words(ft.blocks(PRF_EX99), "PRF Technologies Ltd.") == (
        "PRF Technologies’ LayerBio Enrolls First Patients in Phase 2 Clinical Trial of OcuRing™-K Following IRB Approval")
    assert ft.first_words(ft.blocks(JIADE_EX99), "JIADE Ltd") == "JIADE LIMITED Announces 1-for-20 Share Consolidation"
    assert ft.first_words(ft.blocks(QTREX_EX99), "QTREX Quantum Ltd.") == (
        "QTREX Enters Japan Quantum Market Through Commercial Collaboration with AmTechs Corporation")


def test_a_6k_pointing_at_its_exhibit_says_the_exhibits_title():
    asked = []
    pages = {BASE + "zk2636599.htm": POINTER_6K, BASE + "exhibit_99-1.htm": PRF_EX99}

    def read(url):
        asked.append(url)
        return pages[url]

    said = ft.gist(ft.documents(INDEX), "6-K", "PRF Technologies Ltd.", read)
    assert said.startswith("PRF Technologies’ LayerBio Enrolls First Patients")
    assert asked == [BASE + "zk2636599.htm", BASE + "exhibit_99-1.htm"]


def test_a_6k_naming_its_release_isnt_read_twice():
    asked = []
    docs = [{"seq": "1", "desc": "6-K", "url": BASE + "a.htm", "type": "6-K"},
            {"seq": "2", "desc": "EX-99.1", "url": BASE + "b.htm", "type": "EX-99.1"}]
    said = ft.gist(docs, "6-K", "SciSparc Ltd.", lambda url: asked.append(url) or SCISPARC_6K)
    assert said.startswith("SciSparc: Subsidiary") and asked == [BASE + "a.htm"]


def test_a_dateline_sentence_loses_the_dateline_listing_and_defined_terms():
    assert ft.sentence("TEL AVIV, Israel, Dec. 08, 2026 (GLOBE NEWSWIRE) -- SciSparc Ltd. (Nasdaq: SPRC) "
                       "(“Company” or “SciSparc”), today reported a patent. It covers THC.") == (
        "SciSparc Ltd., today reported a patent.")
    assert ft.sentence("NEW YORK, Dec. 9, 2026 /PRNewswire/ -- Acme Corp. (NYSE American: ACM) announced U.S. "
                       "approval. More.") == "Acme Corp. announced U.S. approval."


def test_long_text_is_cut_at_a_word():
    said = ft.first_words([" ".join(["word"] * 80) + "."])
    assert len(said) <= ft.SENTENCE_MAX and said.endswith("word…")


def test_titles_with_abbreviations_are_still_titles():
    assert ft.heading_like("Acme Corp. Announces Pricing of U.S. Offering")
    assert not ft.heading_like("Acme closed the deal. It paid cash")


# -- the SEC source ----------------------------------------------------------------------

AZI_INDEX_URL = "https://www.sec.gov/Archives/edgar/data/1959726/000149315226056179/0001493152-26-056179-index.htm"
AZI_DOC_URL = "https://www.sec.gov/Archives/edgar/data/1959726/000149315226056179/form6-k.htm"
AZI_INDEX = INDEX.replace("/Archives/edgar/data/1801834/000117891326005608/zk2636599.htm",
                          "/Archives/edgar/data/1959726/000149315226056179/form6-k.htm").replace("EX-99.1", "EX-4.1")


def _entry(form, company, cik, acc, link, when="2026-12-10T16:05:08-05:00"):
    return (f"<entry><title>{form} - {company} ({cik:010d}) (Filer)</title>"
            f"<link rel='alternate' type='text/html' href='{link}'/>"
            f"<summary type='html'>&lt;b&gt;Filed:&lt;/b&gt; 2026-12-10 &lt;b&gt;AccNo:&lt;/b&gt; {acc}</summary>"
            f"<updated>{when}</updated></entry>")


FEED = "<feed>" + _entry("6-K", AZI, 1959726, "0001493152-26-056179", AZI_INDEX_URL) + _entry(
    "6-K", "Big Bank PLC", 1111111, "0001111111-26-000001", "https://www.sec.gov/Archives/big-index.htm") + _entry(
    "8-K", "Acme Corp", 2222222, "0002222222-26-000002", "https://www.sec.gov/Archives/acme-index.htm") + "</feed>"


class _Sec:
    """EDGAR, from pages in memory; a page that's an exception raises."""

    def __init__(self, pages: dict) -> None:
        self.pages = pages
        self.asked: list[str] = []

    def get(self, url, params=None, **kw):
        self.asked.append(url)
        page = self.pages[url]
        if isinstance(page, Exception):
            raise page
        return page


def _edgar(pages: dict) -> tuple[nr.Edgar, _Sec]:
    sec = _Sec(pages)
    edgar = nr.Edgar("Test Reader test@example.com", ("6-K",), fetch=sec)
    edgar.gap = 0
    edgar._tickers = {1959726: ["AZI"], 1111111: ["BIG"], 2222222: ["ACME"]}
    edgar._tickers_day = datetime.now(nr.ET).date()
    edgar.wanted = lambda raw: raw.tickers != ["BIG"]          # the room's small-cap rule
    return edgar, sec


def test_the_sec_source_reads_a_small_cap_6k_before_it_goes_out():
    azi_doc = (HERE / "sec_filings" / "azi_6k_2026-12-10.htm").read_text(encoding="utf-8")
    edgar, sec = _edgar({AZI_INDEX_URL: AZI_INDEX, AZI_DOC_URL: azi_doc})
    by_ticker = {r.tickers[0]: r for r in edgar.read(edgar.parse(FEED))}
    assert by_ticker["AZI"].headline == (f"Form 6-K · {AZI} · Entry into Material Definitive Agreements and "
                                         "Completion of Acquisition")
    assert by_ticker["BIG"].headline == "Form 6-K · Big Bank PLC"            # a big cap isn't opened
    assert by_ticker["ACME"].headline == "Form 8-K · Acme Corp"              # nor another form
    assert sec.asked == [AZI_INDEX_URL, AZI_DOC_URL]
    again = {r.tickers[0]: r for r in edgar.read(edgar.parse(FEED))}     # the feed repeats it: no new reads
    assert again["AZI"].headline == by_ticker["AZI"].headline and len(sec.asked) == 2


def test_a_6k_that_cant_be_read_waits_then_goes_out_plain():
    edgar, sec = _edgar({AZI_INDEX_URL: nr.FeedError("HTTP 503")})
    first = edgar.read(edgar.parse(FEED), first=True)
    assert sorted(r.tickers[0] for r in first) == ["ACME", "BIG"]           # AZI held back
    assert edgar.read([]) == []                                              # second try
    (azi,) = edgar.read([])                                                  # third: out as it is
    assert azi.headline == f"Form 6-K · {AZI}" and azi.backfill               # out at start-up: no chime
    assert sec.asked == [AZI_INDEX_URL] * 3
    assert [r.headline for r in edgar.read(edgar.parse(FEED)) if r.tickers == ["AZI"]] == [f"Form 6-K · {AZI}"]


def test_only_so_many_filings_are_opened_a_poll_newest_first():
    entries = "".join(_entry("6-K", f"Tiny {i} Ltd", 3000000 + i, f"0003000000-26-{i:06d}",
                             f"https://www.sec.gov/Archives/tiny{i}-index.htm", when=f"2026-12-10T10:{i:02d}:00-05:00")
                      for i in range(10))
    pages = {f"https://www.sec.gov/Archives/tiny{i}-index.htm": "" for i in range(10)}
    edgar, sec = _edgar(pages)
    edgar._tickers = {3000000 + i: [f"TNY{i}"] for i in range(10)}
    out = edgar.read(edgar.parse(f"<feed>{entries}</feed>"))
    assert sorted(r.tickers[0] for r in out) == [f"TNY{i}" for i in range(2, 10)]
    assert sorted(r.tickers[0] for r in edgar.read([])) == ["TNY0", "TNY1"]


def test_the_room_tells_the_sec_source_which_filings_it_would_keep(tmp_path):
    from webscan.hub import Hub
    from webscan.settings import Settings

    class _Caps:
        def refresh(self):
            pass

        def facts(self, sym):
            return {"TINY": (50e6, 2.0), "HUGE": (50e9, 300.0)}.get(sym, (None, None))

    edgar = nr.Edgar("Test Reader test@example.com", ("6-K",))
    room = nr.NewsRoom(Hub(), Settings(), symbols=lambda: [], history_dir=tmp_path, caps=_Caps(), sources=[edgar],
                       clock=lambda: datetime(2026, 12, 10, 17, 0, tzinfo=nr.ET).timestamp())
    assert edgar.wanted == room.worth_reading
    now_ms = int(datetime(2026, 12, 10, 16, 5, tzinfo=nr.ET).timestamp() * 1000)
    raw = lambda sym, ms=now_ms: nr.Raw("SEC", ms, "Form 6-K · X", "u", [sym], kind="sec", form="6-K")
    assert room.worth_reading(raw("TINY")) and not room.worth_reading(raw("HUGE"))
    assert not room.worth_reading(raw("TINY", now_ms - 3 * 86400_000))        # past the age limit
