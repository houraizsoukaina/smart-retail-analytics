from pathlib import Path
import re

from docx import Document
from docx.shared import Inches


def md_to_docx(md_path: Path, docx_path: Path, resource_dir: Path):
    text = md_path.read_text(encoding='utf-8')
    doc = Document()

    for line in text.splitlines():
        line = line.rstrip()
        if line.startswith('# '):
            doc.add_heading(line[2:].strip(), level=1)
        elif line.startswith('## '):
            doc.add_heading(line[3:].strip(), level=2)
        elif line.startswith('### '):
            doc.add_heading(line[4:].strip(), level=3)
        else:
            # image
            m = re.match(r'!\[.*?\]\((.+?)\)', line)
            if m:
                img_rel = m.group(1)
                img_path = resource_dir / img_rel if not Path(img_rel).is_absolute() else Path(img_rel)
                if img_path.exists():
                    try:
                        doc.add_picture(str(img_path), width=Inches(6))
                    except Exception:
                        doc.add_paragraph(f'[Image: {img_path.name} (failed to insert)]')
                else:
                    doc.add_paragraph(f'[Image missing: {img_rel}]')
                continue

            # bullet list
            if line.strip().startswith('- '):
                doc.add_paragraph(line.strip()[2:].strip(), style='List Bullet')
                continue

            # empty line
            if line.strip() == '':
                doc.add_paragraph('')
                continue

            # normal paragraph
            doc.add_paragraph(line)

    doc.save(str(docx_path))


if __name__ == '__main__':
    md = Path('reports/rapport_academique.md')
    out = Path('reports/rapport_academique.docx')
    resources = Path('reports')
    if not md.exists():
        print('Markdown source not found:', md)
        raise SystemExit(1)
    md_to_docx(md, out, resources)
    print('Generated', out)
