"""零依赖的最小 PDF 生成器：为每个稿号生成一页含稿号文字的完稿 PDF。

只依赖标准库，避免在容器里引入重量级 PDF 库。
"""
from __future__ import annotations


def build_pdf(manuscript: str, title: str = "Final Manuscript") -> bytes:
    text_line1 = f"Manuscript: {manuscript}"
    text_line2 = "Status: final - ready for proofreading"

    def esc(s: str) -> str:
        return s.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")

    stream = (
        "BT\n"
        "/F1 18 Tf\n"
        "72 720 Td\n"
        f"({esc(title)}) Tj\n"
        "0 -28 Td\n"
        "/F2 14 Tf\n"
        f"({esc(text_line1)}) Tj\n"
        "0 -22 Td\n"
        f"({esc(text_line2)}) Tj\n"
        "ET\n"
    )
    stream_bytes = stream.encode("latin-1", "replace")

    objects: list[bytes] = []
    objects.append(b"<< /Type /Catalog /Pages 2 0 R >>")
    objects.append(b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>")
    objects.append(
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792]"
        b" /Resources << /Font << /F1 4 0 R /F2 5 0 R >> >> /Contents 6 0 R >>"
    )
    objects.append(b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>")
    objects.append(b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")
    objects.append(
        b"<< /Length " + str(len(stream_bytes)).encode() + b" >>\nstream\n"
        + stream_bytes + b"\nendstream"
    )

    out = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets = [0]
    for i, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out += f"{i} 0 obj\n".encode() + body + b"\nendobj\n"
    xref_pos = len(out)
    out += f"xref\n0 {len(objects) + 1}\n".encode()
    out += b"0000000000 65535 f \n"
    for off in offsets[1:]:
        out += f"{off:010d} 00000 n \n".encode()
    out += (
        f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\n"
        f"startxref\n{xref_pos}\n%%EOF\n"
    ).encode()
    return bytes(out)
