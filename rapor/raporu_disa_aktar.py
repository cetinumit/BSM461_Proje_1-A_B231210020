"""Birleştirilmiş Markdown'ı Git dışına A4 PDF ve düzenlenebilir DOCX olarak çıkarır."""

import argparse
import base64
import html as entities
import io
import re
import subprocess
import tempfile
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from lxml import etree as E, html
from markdown import Markdown
from PIL import Image


HERE = Path(__file__).resolve().parent
BASE = "BSM461_Proje_1-A_B231210020"
CHROME = next((p for p in (Path("C:/Program Files/Google/Chrome/Application/chrome.exe"),
                            Path("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")) if p.exists()),
              Path("google-chrome"))
CSS = """
@page { size: A4; margin: 16mm 17mm 17mm; @bottom-center { content: counter(page) " / " counter(pages); font: 11pt Arial; color: #43546a; } }
* { box-sizing: border-box; }
body { margin: 0; font: 11pt/1.23 Arial, sans-serif; color: #182431; }
h1,h2,h3,h4 { color: #163653; line-height: 1.18; break-after: avoid; }
h1 { font-size: 18pt; border-bottom: 0.7pt solid #c3d2df; padding-bottom: .14em; margin: .92em 0 .5em; }
h2 { font-size: 14pt; margin: .82em 0 .38em; }
h3,h4 { font-size: 11.5pt; margin: .75em 0 .35em; }
p,li { orphans: 2; widows: 2; overflow-wrap: anywhere; }
p { margin: .35em 0 .63em; }
ul,ol { margin: .35em 0 .6em; padding-left: 1.5em; }
li p { margin: 0; }
a { color: #184c76; text-decoration: none; }
code { font: inherit; overflow-wrap: anywhere; color: #163653; }
pre { white-space: pre-wrap; overflow-wrap: anywhere; background: #f1f5f8; padding: 5pt; font: 11pt/1.17 Consolas, monospace; }
table { border-collapse: collapse; width: 100%; margin: .5em 0 .68em; }
thead { display: table-header-group; }
th,td { border: .5pt solid #c2d1df; text-align: left; padding: 3.5pt 4pt; vertical-align: top; overflow-wrap: break-word; }
th { background: #eaf1f8; color: #163653; }
tr { break-inside: avoid; }
figure { margin: 3mm auto; break-inside: avoid; text-align: center; }
figure img { display:block; margin:auto; max-width:100%; max-height:68mm; object-fit:contain; }
figure img[alt*="Sadeleştirilmiş"], figure img[alt*="hata oranı, UTC"] { max-height: 100mm; }
figcaption { margin: 1.5mm 0 0; color: #304b64; text-align: left; }
.cover { padding-top: 25mm; break-after: page; }
.cover h1 { font-size: 30pt; border: none; }
.cover table td:first-child { width: 26%; }
.appendix { break-before: page; }
.appendix figure img { max-height: 117mm; }
"""


def parse(markdown_text, base):
    rendered = Markdown(extensions=["tables", "fenced_code", "sane_lists"]).convert(markdown_text)
    root = html.fragment_fromstring(rendered, create_parent="div")
    for node in root.xpath(".//script | .//iframe | .//object"):
        node.drop_tree()
    for link in root.xpath(".//a[@href]"):            # yerel bağlantılar PDF'te açılmaz: teslim etiketindeki GitHub adresine çevir
        href = link.get("href")
        if not re.match(r"(https?:|mailto:|#)", href):
            target = (base / href).resolve().relative_to(HERE.parent).as_posix()
            link.set("href", f"https://github.com/cetinumit/BSM461_Proje_1-A_B231210020/blob/teslim/{target}")
    for title in root.xpath(".//h1[starts-with(., '13.')]"):      # katkı beyanı ana raporun tek başına son sayfası
        title.set("style", "break-before: page")
    for img in root.xpath(".//img"):
        path = (base / img.get("src")).resolve()
        if not path.is_file() or path.suffix.lower() != ".png":
            raise ValueError(f"Yerel PNG kaynağı bulunamadı: {path}")
        caption = img.get("alt", "")
        img.set("src", "data:image/png;base64," + base64.b64encode(path.read_bytes()).decode())
        parent = img.getparent()
        if parent.tag != "p" or len(parent) != 1 or (parent.text or "").strip():
            continue
        nxt = parent.getnext()
        caption_node = E.Element("figcaption")
        if nxt is not None and nxt.tag == "p" and nxt.text_content().lstrip().startswith("Şekil "):
            caption_node.text = nxt.text
            for child in list(nxt):
                caption_node.append(child)
            nxt.drop_tree()
        else:
            caption_node.text = caption
        parent.tag = "figure"
        parent.append(caption_node)
    return root


def markup(parts, include_appendix):
    classes = ("cover", "main", "appendix")
    content = "".join(f'<section class="{style}">{html.tostring(part, encoding="unicode")}</section>'
                      for style, part in zip(classes, parts if include_appendix else parts[:2]))
    return f'<!doctype html><html lang="tr"><meta charset="utf-8"><title>BSM461 rapor taslağı</title><style>{CSS}</style><body>{content}</body></html>'


def render_pdf(source, output, profile, chrome):
    result = subprocess.run(
        [str(chrome), "--headless", "--no-sandbox", "--disable-gpu", "--disable-software-rasterizer",
         "--disable-background-networking", "--no-first-run", "--no-pdf-header-footer",
         f"--user-data-dir={profile}", f"--print-to-pdf={output}", source.as_uri()],
        capture_output=True, timeout=110, check=False
    )
    if result.returncode or not output.exists():
        raise RuntimeError(result.stderr.decode(errors="replace")[-1800:])
    return len(re.findall(rb"/Type\s*/Page\b", output.read_bytes()))


W = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
R = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
REL = "http://schemas.openxmlformats.org/package/2006/relationships"
CT = "http://schemas.openxmlformats.org/package/2006/content-types"
NS = {"w": W, "r": R}


def sub(parent, tag, **attrs):
    return E.SubElement(parent, f"{{{W}}}{tag}", {f"{{{W}}}{k}": str(v) for k, v in attrs.items()})


class WordDocument:
    def __init__(self):
        self.root = E.Element(f"{{{W}}}document", nsmap=NS)
        self.body = sub(self.root, "body")
        self.rels = E.Element(f"{{{REL}}}Relationships")
        self.media = []
        self.rel("rFooter", "footer", "footer1.xml")

    def rel(self, key, kind, target, external=False):
        node = E.SubElement(self.rels, f"{{{REL}}}Relationship",
                            Id=key, Type=f"{R}/{kind}", Target=target)
        if external:
            node.set("TargetMode", "External")

    def run(self, para, text, bold=False, italic=False, size=22):
        if not text:
            return
        run = sub(para, "r")
        fmt = sub(run, "rPr")
        sub(fmt, "rFonts", ascii="Arial", hAnsi="Arial")
        sub(fmt, "sz", val=size)
        if bold:
            sub(fmt, "b")
        if italic:
            sub(fmt, "i")
        for i, line in enumerate(text.split("\n")):
            if i:
                sub(run, "br")
            work = sub(run, "t")
            work.set("{http://www.w3.org/XML/1998/namespace}space", "preserve")
            work.text = line

    def inline(self, dest, text, bold=False, italic=False, size=22):
        self.run(dest, text.text, bold, italic, size)
        for node in text:
            if node.tag == "br":
                sub(sub(dest, "r"), "br")
            elif node.tag == "a" and node.get("href", "").startswith("https://"):
                key = f"rLink{len(self.rels)}"
                self.rel(key, "hyperlink", node.get("href"), external=True)
                link = E.SubElement(dest, f"{{{W}}}hyperlink", {f"{{{R}}}id": key})
                self.inline(link, node, bold, italic, size)
            else:
                self.inline(dest, node, bold or node.tag in {"b", "strong"},
                            italic or node.tag in {"em", "i"}, size)
            self.run(dest, node.tail, bold, italic, size)

    def paragraph(self, parent, text, prefix="", level=0, after=90):
        para = sub(parent, "p")
        props = sub(para, "pPr")
        if level:
            sub(props, "keepNext")
        sub(props, "spacing", before=120 if level else 0, after=after, line=292, lineRule="auto")
        if level:
            sub(props, "outlineLvl", val=level - 1)
        self.run(para, prefix)
        self.inline(para, text, bool(level), size={1: 34, 2: 27, 3: 23}.get(level, 22))
        return para

    def picture(self, parent, image, max_height=100):
        raw = base64.b64decode(image.get("src").split(",", 1)[1])
        with Image.open(io.BytesIO(raw)) as pic:
            width, height = pic.size
        factor = min(173 / width, max_height / height)
        cx, cy = round(width * factor * 36000), round(height * factor * 36000)
        i = len(self.media) + 1
        name = f"gorsel-{i}.png"
        self.media.append((name, raw))
        self.rel(f"rImg{i}", "image", f"media/{name}")
        para = sub(parent, "p")
        sub(sub(para, "pPr"), "jc", val="center")
        label = entities.escape(image.get("alt", name), quote=True)
        drawing = f"""<w:drawing xmlns:w="{W}" xmlns:r="{R}"
 xmlns:wp="http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing"
 xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main"
 xmlns:pic="http://schemas.openxmlformats.org/drawingml/2006/picture">
 <wp:inline><wp:extent cx="{cx}" cy="{cy}"/><wp:docPr id="{i}" name="{label}"/>
 <a:graphic><a:graphicData uri="http://schemas.openxmlformats.org/drawingml/2006/picture">
 <pic:pic><pic:nvPicPr><pic:cNvPr id="{i}" name="{label}"/><pic:cNvPicPr/></pic:nvPicPr>
 <pic:blipFill><a:blip r:embed="rImg{i}"/><a:stretch><a:fillRect/></a:stretch></pic:blipFill>
 <pic:spPr><a:xfrm><a:off x="0" y="0"/><a:ext cx="{cx}" cy="{cy}"/></a:xfrm>
 <a:prstGeom prst="rect"><a:avLst/></a:prstGeom></pic:spPr></pic:pic>
 </a:graphicData></a:graphic></wp:inline></w:drawing>"""
        sub(para, "r").append(E.fromstring(drawing.encode()))

    def table(self, element, parent):
        table = sub(parent, "tbl")
        properties = sub(table, "tblPr")
        sub(properties, "tblW", type="pct", w=5000)
        borders = sub(properties, "tblBorders")
        for side in ("top", "bottom", "left", "right", "insideH", "insideV"):
            sub(borders, side, val="single", sz=4, color="C2D1DF")
        rows = element.xpath("./thead/tr|./tbody/tr|./tr")
        columns = max(len(row) for row in rows)
        grid = sub(table, "tblGrid")
        for _ in range(columns):
            sub(grid, "gridCol", w=9800 // columns)
        for row in rows:
            dest = sub(table, "tr")
            fmt = sub(dest, "trPr")
            sub(fmt, "cantSplit")
            if row.getparent().tag == "thead":
                sub(fmt, "tblHeader")
            for cell in row:
                td = sub(dest, "tc")
                if cell.tag == "th":
                    sub(sub(td, "tcPr"), "shd", fill="EAF1F8")
                self.paragraph(td, cell, after=35)

    def blocks(self, element, parent, appendix=False):
        for child in element:
            tag = child.tag
            if re.fullmatch(r"h[1-6]", tag):
                self.paragraph(parent, child, level=int(tag[1]))
            elif tag in {"p", "pre", "figcaption"}:
                self.paragraph(parent, child)
            elif tag == "figure":
                for entry in child:
                    if entry.tag == "img":
                        wide = any(word in entry.get("alt", "")
                                   for word in ("Sadeleştirilmiş", "hata oranı, UTC"))
                        self.picture(parent, entry, 119 if wide else 111 if appendix else 73)
                    else:
                        self.paragraph(parent, entry)
            elif tag == "table":
                self.table(child, parent)
            elif tag in {"ul", "ol"}:
                for i, li in enumerate(child, 1):
                    self.paragraph(parent, li, prefix=f"{i}. " if tag == "ol" else "• ")
            else:
                self.blocks(child, parent, appendix)

    def save(self, parts, target):
        for i, part in enumerate(parts):
            if i in (1, 2):
                sub(sub(sub(self.body, "p"), "r"), "br", type="page")
            self.blocks(part, self.body, appendix=i == 2)
        section = sub(self.body, "sectPr")
        E.SubElement(section, f"{{{W}}}footerReference", {f"{{{W}}}type":"default", f"{{{R}}}id":"rFooter"})
        sub(section, "pgSz", w=11906, h=16838)
        sub(section, "pgMar", top=907, bottom=964, left=964, right=964, header=400, footer=420)
        footer = E.Element(f"{{{W}}}ftr", nsmap=NS)
        paragraph = sub(footer, "p")
        sub(sub(paragraph, "pPr"), "jc", val="center")
        sub(paragraph, "fldSimple", instr="PAGE")
        types = E.Element(f"{{{CT}}}Types")
        for ext, typ in [("rels", "application/vnd.openxmlformats-package.relationships+xml"),
                         ("xml", "application/xml"), ("png", "image/png")]:
            E.SubElement(types, f"{{{CT}}}Default", Extension=ext, ContentType=typ)
        for name, typ in [("document", "document.main"), ("footer1", "footer")]:
            E.SubElement(types, f"{{{CT}}}Override", PartName=f"/word/{name}.xml",
                         ContentType=f"application/vnd.openxmlformats-officedocument.wordprocessingml.{typ}+xml")
        root_rels = E.Element(f"{{{REL}}}Relationships")
        E.SubElement(root_rels, f"{{{REL}}}Relationship",
                     Id="main", Type=f"{R}/officeDocument", Target="word/document.xml")
        files = {"[Content_Types].xml": types, "_rels/.rels": root_rels, "word/document.xml": self.root,
                 "word/_rels/document.xml.rels": self.rels, "word/footer1.xml": footer}
        with ZipFile(target, "w", ZIP_DEFLATED) as package:
            for name, tree in files.items():
                package.writestr(name, E.tostring(tree, encoding="UTF-8", xml_declaration=True))
            for name, content in self.media:
                package.writestr(f"word/media/{name}", content)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kaynak", type=Path, default=HERE / "teslim_taslagi.md")
    parser.add_argument("--cikti", type=Path, default=HERE.parent.parent / "teslim-taslak")
    parser.add_argument("--chrome", type=Path, default=CHROME)
    args = parser.parse_args()
    output = args.cikti.resolve()
    if output.is_relative_to(HERE.parent):
        parser.error("PDF ve DOCX için Git deposu dışında bir çıktı klasörü kullanın.")
    text = args.kaynak.read_text(encoding="utf-8")
    cover, content = text.split("# 2. Özet", 1)
    main_text, appendix = content.split("\n# Ekler", 1)
    parts = [parse(t, args.kaynak.resolve().parent)
             for t in [cover, "# 2. Özet" + main_text, "# Ekler" + appendix]]
    output.mkdir(parents=True, exist_ok=True)
    name = BASE + ("_TASLAK" if "Rapor taslağı" in text else "")      # commit kimliği yazılınca asıl teslim adı
    docx = output / f"{name}.docx"
    WordDocument().save(parts, docx)
    with tempfile.TemporaryDirectory(prefix="bsm461-rapor-") as tmp:
        directory = Path(tmp)
        counts = []
        for label in ("ana", "tum"):
            page = directory / f"{label}.html"
            path = output / f"{name}.pdf" if label == "tum" else directory / "ana.pdf"
            page.write_text(markup(parts, label == "tum"), encoding="utf-8")
            counts.append(render_pdf(page, path, directory / f"profile-{label}", args.chrome))
    if counts[0] <= 0 or counts[1] <= counts[0]:
        raise RuntimeError(f"Ana/ek sayfa sayıları doğrulanamadı: {counts}")
    print(f"PDF: ana {counts[0]} sayfa, ekler {counts[1]-counts[0]} sayfa, toplam {counts[1]} sayfa.")
    print(f"DOCX: {docx}")
    if counts[0] > 25:
        raise SystemExit("Ana rapor sınırı aşıldı.")


if __name__ == "__main__":
    main()
