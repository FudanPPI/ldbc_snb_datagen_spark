#!/usr/bin/env python3
"""按《数据论文模板》排版数据论文 docx。

流程：规范化 markdown 标题空格 -> 由模板补齐参考样式 -> pandoc 生成 docx
     -> 按模板要求设置字体、字号、行距、缩进、表题与表格框线。

用法：
    python3.8 scripts/format-data-paper.py [md] [docx] [template]

默认处理 docs/submission/数据论文-2023YFB4502703-001.md，
以 docs/submission/数据论文模板.docx 为样式与版面基准。
依赖：pandoc、python-docx（python3.8 及以上）。
"""
import os
import re
import subprocess
import sys
import tempfile

from docx import Document
from docx.enum.style import WD_STYLE_TYPE
from docx.enum.table import WD_ALIGN_VERTICAL
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Pt

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SUB = os.path.join(REPO, 'docs', 'submission')
DEFAULT_MD = os.path.join(SUB, '数据论文-2023YFB4502703-001.md')
DEFAULT_TPL = os.path.join(SUB, '数据论文模板.docx')

# 模板要求：模板只定义了 Heading 2/3/4，一级标题需自行补齐
HEADING_PT = {'Heading 1': 14, 'Heading 2': 12, 'Heading 3': 10.5}


def norm_md(path):
    """模板示例为“1  数据采集和处理方法”，章节号与标题间用两个空格。"""
    out = []
    for ln in open(path, encoding='utf-8').read().split('\n'):
        m = re.match(r'^(#{1,3}) (\d+(?:\.\d+)*) +(\S.*)$', ln)
        if m:
            ln = f'{m.group(1)} {m.group(2)}  {m.group(3)}'
        elif re.match(r'^# 引 +言$', ln):
            ln = '# 引  言'
        elif re.match(r'^# 致 +谢$', ln):
            ln = '# 致  谢'
        out.append(ln)
    open(path, 'w', encoding='utf-8').write('\n'.join(out))


def build_ref(tpl, ref):
    """以模板为底，补齐一至三级标题样式（宋体 + Times New Roman，顶格）。"""
    d = Document(tpl)
    st = d.styles

    def tune(s, size, outline):
        s.font.size = Pt(size)
        s.font.bold = True
        s.font.name = 'Times New Roman'
        rpr = s.element.get_or_add_rPr()
        rf = rpr.find(qn('w:rFonts'))
        if rf is None:
            rf = OxmlElement('w:rFonts')
            rpr.insert(0, rf)
        rf.set(qn('w:ascii'), 'Times New Roman')
        rf.set(qn('w:hAnsi'), 'Times New Roman')
        rf.set(qn('w:eastAsia'), '宋体')
        pf = s.paragraph_format
        pf.first_line_indent = Pt(0)
        pf.left_indent = Pt(0)
        pf.space_before = Pt(6)
        pf.space_after = Pt(3)
        pf.line_spacing = 1.15
        pf.alignment = WD_ALIGN_PARAGRAPH.LEFT
        pf.keep_with_next = True
        ppr = s.element.get_or_add_pPr()
        el = ppr.find(qn('w:outlineLvl'))
        if el is None:
            el = OxmlElement('w:outlineLvl')
            ppr.append(el)
        el.set(qn('w:val'), str(outline))
        ind = ppr.find(qn('w:ind'))
        if ind is not None:
            ppr.remove(ind)

    try:
        h1 = st['Heading 1']
    except KeyError:
        h1 = st.add_style('Heading 1', WD_STYLE_TYPE.PARAGRAPH)
        h1.base_style = st['Heading 2']
    tune(h1, 14, 0)
    tune(st['Heading 2'], 12, 1)
    tune(st['Heading 3'], 10.5, 2)
    d.save(ref)


def set_run_font(run, ea='宋体', latin='Times New Roman'):
    run.font.name = latin
    rpr = run._element.get_or_add_rPr()
    e = rpr.find(qn('w:rFonts'))
    if e is None:
        e = OxmlElement('w:rFonts')
        rpr.insert(0, e)
    e.set(qn('w:ascii'), latin)
    e.set(qn('w:hAnsi'), latin)
    e.set(qn('w:eastAsia'), ea)
    e.set(qn('w:cs'), latin)


def set_ind(p, first_chars=0):
    ppr = p._p.get_or_add_pPr()
    ind = ppr.find(qn('w:ind'))
    if ind is None:
        ind = OxmlElement('w:ind')
        ppr.append(ind)
    for a in ('w:firstLine', 'w:firstLineChars', 'w:left', 'w:leftChars', 'w:hanging'):
        if ind.get(qn(a)) is not None:
            del ind.attrib[qn(a)]
    if first_chars:
        ind.set(qn('w:firstLineChars'), str(first_chars))
        ind.set(qn('w:firstLine'), str(int(10.5 * 20 * first_chars / 100)))


def fmt(p, size, ea='宋体', latin='Times New Roman', bold=None, align=None,
        line=1.15, first=0, before=None, after=None, keep=False):
    pf = p.paragraph_format
    pf.line_spacing = line
    if align is not None:
        pf.alignment = align
    if before is not None:
        pf.space_before = Pt(before)
    if after is not None:
        pf.space_after = Pt(after)
    pf.keep_with_next = keep
    set_ind(p, first)
    for r in p.runs:
        r.font.size = Pt(size)
        if bold is not None:
            r.font.bold = bold
        set_run_font(r, ea, latin)


def style_paragraphs(docx):
    d = Document(docx)
    seen_title = False
    for p in d.paragraphs:
        t = p.text.strip()
        if not t:
            continue
        st = p.style.name
        if not seen_title:
            # 数据集标题（首段）：16pt 黑体加粗居中，正文样式（不进大纲）
            seen_title = True
            fmt(p, 16, '黑体', 'Times New Roman', True, WD_ALIGN_PARAGRAPH.CENTER, 1.15, 0, 6, 6)
            p.style = d.styles['Normal']
        elif t.startswith('A dataset of'):
            fmt(p, 16, 'Times New Roman', 'Times New Roman', True, WD_ALIGN_PARAGRAPH.CENTER, 1.15, 0, 6, 6)
        elif st in HEADING_PT:
            fmt(p, HEADING_PT[st], '宋体', 'Times New Roman', True,
                WD_ALIGN_PARAGRAPH.LEFT, 1.15, 0, 6, 3, True)
        elif re.match(r'^(耿子端|Ziduan GENG)', t):
            fmt(p, 12, '华文楷体', 'Times New Roman', True, WD_ALIGN_PARAGRAPH.CENTER, 1.15, 0, 0, 6)
            for r in p.runs:  # 通信作者星号同样上标
                if r.text.strip() in ('*', '∗'):
                    r.font.superscript = True
        elif re.match(r'^\d\. (复旦大学|Fudan|Institute|School|College)', t) or t.startswith('*通讯作者') or t.startswith('*论文通信作者') or t.startswith('*Corresponding') or t.startswith('*Email:'):
            fmt(p, 10.5, '华文楷体', 'Times New Roman', False, WD_ALIGN_PARAGRAPH.CENTER, 1.15, 0, 0, 6)
        elif t.startswith('摘要：') or t.startswith('关键词：'):
            fmt(p, 10.5, '华文楷体', 'Times New Roman', None, WD_ALIGN_PARAGRAPH.JUSTIFY, 1.15, 0, 3, 3)
        elif t.startswith('Abstract:') or t.startswith('Keywords:'):
            fmt(p, 10.5, '宋体', 'Times New Roman', None, WD_ALIGN_PARAGRAPH.JUSTIFY, 1.15, 0, 3, 3)
        elif t.startswith('数据库（集）基本信息简介'):
            fmt(p, 10.5, '黑体', 'Times New Roman', True, WD_ALIGN_PARAGRAPH.CENTER, 1.15, 0, 6, 3, True)
        elif re.match(r'^(表|Table)\s?\d', t):
            fmt(p, 9, '宋体', 'Times New Roman', True, WD_ALIGN_PARAGRAPH.CENTER, 1.0, 0, 6, 3, True)
        elif re.match(r'^\[\d+\]', t):
            fmt(p, 9, '宋体', 'Times New Roman', None, WD_ALIGN_PARAGRAPH.LEFT, 1.15, 0, 0, 0)
        else:
            fmt(p, 10.5, '宋体', 'Times New Roman', None, WD_ALIGN_PARAGRAPH.JUSTIFY, 1.15, 200)
    d.save(docx)


def style_tables(docx):
    """模板表格：上下框线 1.5pt，内部 0.5pt，左右无框线，表头加粗并跨页重复。"""
    d = Document(docx)
    for tbl in d.tables:
        tblPr = tbl._tbl.tblPr
        old = tblPr.find(qn('w:tblBorders'))
        if old is not None:
            tblPr.remove(old)
        b = OxmlElement('w:tblBorders')
        for side, val, sz in (('top', 'single', 12), ('left', 'none', 0), ('bottom', 'single', 12),
                              ('right', 'none', 0), ('insideH', 'single', 4), ('insideV', 'single', 4)):
            e = OxmlElement('w:' + side)
            e.set(qn('w:val'), val)
            e.set(qn('w:sz'), str(sz))
            e.set(qn('w:space'), '0')
            e.set(qn('w:color'), 'auto')
            b.append(e)
        tblPr.append(b)

        lay = tblPr.find(qn('w:tblLayout'))
        if lay is not None:
            tblPr.remove(lay)
        w = tblPr.find(qn('w:tblW'))
        if w is None:
            w = OxmlElement('w:tblW')
            tblPr.append(w)
        w.set(qn('w:type'), 'pct')
        w.set(qn('w:w'), '5000')

        grid = tbl._tbl.find(qn('w:tblGrid'))
        n = len(tbl.rows[0].cells)
        if grid is None:
            grid = OxmlElement('w:tblGrid')
            tbl._tbl.insert(list(tbl._tbl).index(tblPr) + 1, grid)
        for _ in range(n - len(grid.findall(qn('w:gridCol')))):
            gc = OxmlElement('w:gridCol')
            gc.set(qn('w:w'), str(int(9026 / n)))
            grid.append(gc)

        for ri, row in enumerate(tbl.rows):
            if ri == 0:
                trPr = row._tr.get_or_add_trPr()
                if trPr.find(qn('w:tblHeader')) is None:
                    trPr.append(OxmlElement('w:tblHeader'))
            for cell in row.cells:
                cell.vertical_alignment = WD_ALIGN_VERTICAL.CENTER
                for p in cell.paragraphs:
                    pf = p.paragraph_format
                    pf.line_spacing = 1.0
                    pf.space_before = Pt(1)
                    pf.space_after = Pt(1)
                    pf.alignment = WD_ALIGN_PARAGRAPH.CENTER
                    set_ind(p, 0)
                    for r in p.runs:
                        r.font.size = Pt(9)
                        if ri == 0:
                            r.font.bold = True
                        set_run_font(r, '宋体', 'Times New Roman')
    d.save(docx)


def main():
    md = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_MD
    docx = sys.argv[2] if len(sys.argv) > 2 else os.path.splitext(md)[0] + '.docx'
    tpl = sys.argv[3] if len(sys.argv) > 3 else DEFAULT_TPL
    for f in (md, tpl):
        if not os.path.isfile(f):
            sys.exit(f'缺少输入文件: {f}')

    norm_md(md)
    ref = os.path.join(tempfile.gettempdir(), 'paper-ref.docx')
    build_ref(tpl, ref)
    subprocess.check_call(['pandoc', md, '-o', docx, '--reference-doc=' + ref])
    style_paragraphs(docx)
    style_tables(docx)
    print(f'已生成 {docx}')


if __name__ == '__main__':
    main()
