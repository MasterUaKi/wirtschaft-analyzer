# File: build_manuscript_docx.py
# Version: 0.3.0 | Release Date: 2026-12-08
# EN: Academic manuscript DOCX generator (English & German editions, v0.3.0) formatted
#     to peer-reviewed journal standards with booktabs tables, repeating headers,
#     non-splitting rows, explicit column widths, numbered equations, and figures.
# DE: Akademischer DOCX-Generator (Englisch & Deutsch, v0.3.0) nach Standards
#     begutachteter Fachzeitschriften mit Booktabs-Tabellen, Formeln und Abbildungen.

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from docx import Document
from docx.enum.style import WD_STYLE_TYPE
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn
from docx.shared import Cm, Pt, RGBColor


def _set_cell_shading(cell: Any, hex_color: str) -> None:
    shading = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{hex_color}"/>')
    cell._tc.get_or_add_tcPr().append(shading)


def _set_cell_width_cm(cell: Any, width_cm: float) -> None:
    twips = int(round(width_cm * 566.929))
    tc_pr = cell._tc.get_or_add_tcPr()
    tc_w = parse_xml(f'<w:tcW {nsdecls("w")} w:w="{twips}" w:type="dxa"/>')
    tc_pr.append(tc_w)


def _set_row_cant_split(row: Any) -> None:
    tr_pr = row._tr.get_or_add_trPr()
    tr_pr.append(parse_xml(f'<w:cantSplit {nsdecls("w")}/>'))


def _set_row_tbl_header(row: Any) -> None:
    tr_pr = row._tr.get_or_add_trPr()
    tr_pr.append(parse_xml(f'<w:tblHeader {nsdecls("w")}/>'))


def _set_booktabs_borders(table: Any) -> None:
    tbl_pr = table._tbl.tblPr
    borders = parse_xml(
        f'<w:tblBorders {nsdecls("w")}>'
        '<w:top w:val="single" w:sz="8" w:space="0" w:color="111827"/>'
        '<w:bottom w:val="single" w:sz="8" w:space="0" w:color="111827"/>'
        '<w:insideH w:val="single" w:sz="2" w:space="0" w:color="E5E7EB"/>'
        '<w:left w:val="none"/>'
        '<w:right w:val="none"/>'
        '<w:insideV w:val="none"/>'
        "</w:tblBorders>"
    )
    tbl_pr.append(borders)


def _set_row_bottom_border(row: Any, size: str = "6", color: str = "111827") -> None:
    for cell in row.cells:
        tc_pr = cell._tc.get_or_add_tcPr()
        border = parse_xml(
            f'<w:tcBorders {nsdecls("w")}>'
            f'<w:bottom w:val="single" w:sz="{size}" w:space="0" w:color="{color}"/>'
            "</w:tcBorders>"
        )
        tc_pr.append(border)


def _add_page_number_footer(section: Any, running_head: str) -> None:
    header = section.header
    hp = header.paragraphs[0]
    hp.alignment = WD_ALIGN_PARAGRAPH.RIGHT
    hrun = hp.add_run(running_head)
    hrun.font.name = "Times New Roman"
    hrun.font.size = Pt(9)
    hrun.font.italic = True
    hrun.font.color.rgb = RGBColor(0x4B, 0x55, 0x63)

    footer = section.footer
    fp = footer.paragraphs[0]
    fp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    fld_simple = OxmlElement("w:fldSimple")
    fld_simple.set(qn("w:instr"), "PAGE")
    fp._p.append(fld_simple)


class AcademicJournalDocxBuilder:
    def __init__(self, lang: str = "en", base_dir: Optional[Path] = None) -> None:
        self.lang = lang.lower().strip()
        self.base_dir = base_dir or Path(__file__).resolve().parent
        self.doc = Document()
        self._configure_page_and_styles()

    def _configure_page_and_styles(self) -> None:
        for section in self.doc.sections:
            section.page_width = Cm(21.0)
            section.page_height = Cm(29.7)
            section.top_margin = Cm(2.2)
            section.bottom_margin = Cm(2.2)
            section.left_margin = Cm(2.2)
            section.right_margin = Cm(2.2)

        normal = self.doc.styles["Normal"]
        normal.font.name = "Times New Roman"
        normal.font.size = Pt(11)
        normal.font.color.rgb = RGBColor(0x11, 0x18, 0x27)
        normal.paragraph_format.line_spacing = 1.4
        normal.paragraph_format.space_after = Pt(5)
        normal.paragraph_format.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY

        for level, size_pt in ((1, 13), (2, 11.5), (3, 11)):
            st = self.doc.styles[f"Heading {level}"]
            st.font.name = "Times New Roman"
            st.font.size = Pt(size_pt)
            st.font.bold = True
            st.font.italic = level == 3
            st.font.color.rgb = RGBColor(0x0F, 0x17, 0x2A)
            st.paragraph_format.space_before = Pt(12 if level == 1 else 8)
            st.paragraph_format.space_after = Pt(4)
            st.paragraph_format.keep_with_next = True

        if "CaptionStyle" not in self.doc.styles:
            cap = self.doc.styles.add_style("CaptionStyle", WD_STYLE_TYPE.PARAGRAPH)
            cap.font.name = "Times New Roman"
            cap.font.size = Pt(9.5)
            cap.font.bold = True
            cap.font.color.rgb = RGBColor(0x1F, 0x29, 0x37)
            cap.paragraph_format.space_before = Pt(8)
            cap.paragraph_format.space_after = Pt(3)
            cap.paragraph_format.keep_with_next = True

    def build_from_spec(self, spec: Dict[str, Any], output_path: Path) -> Path:
        running_head = str(spec.get("running_head") or "PyCognition & wirtschaft-analyzer (2026)")
        _add_page_number_footer(self.doc.sections[0], running_head)

        title_p = self.doc.add_paragraph()
        title_p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        title_p.paragraph_format.space_after = Pt(8)
        trun = title_p.add_run(str(spec["title"]))
        trun.font.name = "Times New Roman"
        trun.font.size = Pt(15.5)
        trun.font.bold = True

        auth_p = self.doc.add_paragraph()
        auth_p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        auth_p.paragraph_format.space_after = Pt(2)
        arun = auth_p.add_run(str(spec.get("author", "Oleh Riabtsev")))
        arun.font.name = "Times New Roman"
        arun.font.size = Pt(11.5)
        arun.font.bold = True

        aff_p = self.doc.add_paragraph()
        aff_p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        aff_p.paragraph_format.space_after = Pt(10)
        aff_run = aff_p.add_run(str(spec.get("affiliation", "Universität Vechta, Vechta, Germany")))
        aff_run.font.name = "Times New Roman"
        aff_run.font.size = Pt(10)
        aff_run.font.italic = True

        abs_label = "Abstract" if self.lang == "en" else "Zusammenfassung"
        kw_label = "Keywords" if self.lang == "en" else "Schlüsselwörter"

        abs_h = self.doc.add_paragraph()
        abs_h.alignment = WD_ALIGN_PARAGRAPH.LEFT
        abs_h.paragraph_format.space_after = Pt(2)
        ah_run = abs_h.add_run(abs_label)
        ah_run.bold = True
        ah_run.font.size = Pt(11)

        abs_p = self.doc.add_paragraph(str(spec.get("abstract", "")))
        abs_p.paragraph_format.left_indent = Cm(0.6)
        abs_p.paragraph_format.right_indent = Cm(0.6)
        abs_p.paragraph_format.line_spacing = 1.25
        if abs_p.runs:
            abs_p.runs[0].font.size = Pt(10)

        kw_p = self.doc.add_paragraph()
        kw_p.paragraph_format.left_indent = Cm(0.6)
        kw_p.paragraph_format.right_indent = Cm(0.6)
        kw_p.paragraph_format.space_after = Pt(10)
        kw_r1 = kw_p.add_run(f"{kw_label}: ")
        kw_r1.bold = True
        kw_r1.font.size = Pt(10)
        kw_r2 = kw_p.add_run(", ".join(spec.get("keywords", [])))
        kw_r2.italic = True
        kw_r2.font.size = Pt(10)

        for sec in spec.get("sections", []):
            level = int(sec.get("level", 1))
            self.doc.add_heading(str(sec["heading"]), level=level)
            for block in sec.get("blocks", []):
                btype = block.get("type", "paragraph")
                if btype == "paragraph":
                    self.doc.add_paragraph(str(block.get("text", "")))
                elif btype == "equation":
                    self._add_numbered_equation(str(block.get("text", "")), str(block.get("number", "")))
                elif btype == "table":
                    self._add_academic_table(block)
                elif btype == "figure":
                    self._add_figure_block(block)
            for para_text in sec.get("paragraphs", []):
                self.doc.add_paragraph(str(para_text))
            for tbl in sec.get("tables", []):
                self._add_academic_table(tbl)

        refs: List[str] = [str(r) for r in spec.get("references", [])]
        if refs:
            ref_title = "References" if self.lang == "en" else "Literaturverzeichnis"
            self.doc.add_heading(ref_title, level=1)
            for ref in refs:
                rp = self.doc.add_paragraph(ref)
                rp.paragraph_format.left_indent = Cm(0.6)
                rp.paragraph_format.first_line_indent = Cm(-0.6)
                rp.paragraph_format.line_spacing = 1.2
                rp.paragraph_format.space_after = Pt(3)
                if rp.runs:
                    rp.runs[0].font.size = Pt(9.5)

        output_path.parent.mkdir(parents=True, exist_ok=True)
        self.doc.save(str(output_path))
        return output_path

    def _add_numbered_equation(self, eq_text: str, eq_num: str = "") -> None:
        tbl = self.doc.add_table(rows=1, cols=2)
        tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
        tbl.autofit = False
        row = tbl.rows[0]
        _set_row_cant_split(row)
        _set_cell_width_cm(row.cells[0], 14.6)
        _set_cell_width_cm(row.cells[1], 2.0)

        p0 = row.cells[0].paragraphs[0]
        p0.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p0.paragraph_format.space_before = Pt(3)
        p0.paragraph_format.space_after = Pt(3)
        r0 = p0.add_run(eq_text)
        r0.font.name = "Cambria Math"
        r0.font.size = Pt(10)

        p1 = row.cells[1].paragraphs[0]
        p1.alignment = WD_ALIGN_PARAGRAPH.RIGHT
        p1.paragraph_format.space_before = Pt(3)
        p1.paragraph_format.space_after = Pt(3)
        r1 = p1.add_run(eq_num)
        r1.font.name = "Times New Roman"
        r1.font.size = Pt(10)

    def _add_figure_block(self, fig_spec: Dict[str, Any]) -> None:
        rel_path = str(fig_spec.get("path") or "")
        caption = str(fig_spec.get("caption") or "")
        width_cm = float(fig_spec.get("width_cm", 15.5))
        img_path = (self.base_dir / rel_path).resolve()
        if not img_path.is_file():
            return
        p_img = self.doc.add_paragraph()
        p_img.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p_img.paragraph_format.keep_with_next = True
        p_img.add_run().add_picture(str(img_path), width=Cm(width_cm))
        if caption:
            cp = self.doc.add_paragraph(caption, style="CaptionStyle")
            cp.alignment = WD_ALIGN_PARAGRAPH.CENTER

    def _add_academic_table(self, tbl_spec: Dict[str, Any]) -> None:
        caption = str(tbl_spec.get("caption") or "")
        headers: List[str] = [str(h) for h in tbl_spec.get("headers", [])]
        rows: List[List[str]] = [[str(c) for c in r] for r in tbl_spec.get("rows", [])]
        col_widths: Optional[List[float]] = tbl_spec.get("col_widths_cm")
        font_pt: float = float(tbl_spec.get("font_size_pt", 8.5))
        if not headers:
            return

        if caption:
            cp = self.doc.add_paragraph(caption, style="CaptionStyle")
            cp.alignment = WD_ALIGN_PARAGRAPH.LEFT

        table = self.doc.add_table(rows=1 + len(rows), cols=len(headers))
        table.alignment = WD_TABLE_ALIGNMENT.CENTER
        table.autofit = False
        _set_booktabs_borders(table)

        total_cm = 16.6
        widths = (
            [float(w) for w in col_widths]
            if col_widths and len(col_widths) == len(headers)
            else [round(total_cm / len(headers), 2)] * len(headers)
        )

        hdr_row = table.rows[0]
        _set_row_cant_split(hdr_row)
        _set_row_tbl_header(hdr_row)
        _set_row_bottom_border(hdr_row, size="6", color="111827")
        for idx, h_text in enumerate(headers):
            cell = hdr_row.cells[idx]
            _set_cell_width_cm(cell, widths[idx])
            _set_cell_shading(cell, "F3F4F6")
            p = cell.paragraphs[0]
            p.alignment = WD_ALIGN_PARAGRAPH.LEFT
            p.paragraph_format.line_spacing = 1.1
            p.paragraph_format.space_before = Pt(2)
            p.paragraph_format.space_after = Pt(2)
            r = p.add_run(h_text)
            r.bold = True
            r.font.name = "Times New Roman"
            r.font.size = Pt(font_pt)

        for r_idx, r_data in enumerate(rows):
            row = table.rows[r_idx + 1]
            _set_row_cant_split(row)
            for c_idx, val in enumerate(r_data[: len(headers)]):
                cell = row.cells[c_idx]
                _set_cell_width_cm(cell, widths[c_idx])
                p = cell.paragraphs[0]
                p.alignment = WD_ALIGN_PARAGRAPH.LEFT
                p.paragraph_format.line_spacing = 1.1
                p.paragraph_format.space_before = Pt(1.5)
                p.paragraph_format.space_after = Pt(1.5)
                r = p.add_run(val)
                r.font.name = "Times New Roman"
                r.font.size = Pt(font_pt)

        spacer = self.doc.add_paragraph()
        spacer.paragraph_format.space_after = Pt(4)


def main() -> None:
    base_dir = Path(__file__).resolve().parent
    manuscripts_dir = base_dir / "manuscripts"
    specs_dir = manuscripts_dir / "specs"
    out_dir = manuscripts_dir / "output"
    specs_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    for lang_code in ("en", "de"):
        spec_file = specs_dir / f"manuscript_{lang_code}.json"
        if not spec_file.is_file():
            raise FileNotFoundError(f"Missing spec file {spec_file}. Run generate_specs_v030.py first.")
        loaded_spec = json.loads(spec_file.read_text(encoding="utf-8"))
        out_docx = out_dir / f"Riabtsev_2026_PyCognition_WirtschaftAnalyzer_{lang_code.upper()}_v0.3.0.docx"
        builder = AcademicJournalDocxBuilder(lang=lang_code, base_dir=base_dir)
        builder.build_from_spec(loaded_spec, out_docx)
        print(f"Generated DOCX ({lang_code.upper()}): {out_docx}")


if __name__ == "__main__":
    main()
