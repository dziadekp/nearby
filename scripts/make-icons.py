"""Draws the Nearby icon (two white arrows on the app's deep green) and writes every size the
Windows and Mac apps need. Run: python3 scripts/make-icons.py   (needs Pillow)"""
import os, subprocess, sys, tempfile
from PIL import Image, ImageDraw

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GREEN, WHITE = (35, 92, 70, 255), (255, 255, 255, 255)


def draw(size, inset=0.0):
    """One icon at `size` px. `inset` leaves a clear margin (the Mac wants one, Windows doesn't)."""
    big = 1024
    img = Image.new("RGBA", (big, big), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    m = int(big * inset)
    d.rounded_rectangle([m, m, big - m, big - m], radius=int((big - 2 * m) * 0.225), fill=GREEN)
    s = (big - 2 * m) / 1024.0

    def pt(x, y):
        return (m + x * s, m + y * s)

    def arrow(y, right):
        # A thick shaft with a triangular head, pointing right or left.
        x0, x1, half, head, wing = 250, 774, 44, 190, 130
        if right:
            shaft = [pt(x0, y - half), pt(x1 - head + 4, y - half), pt(x1 - head + 4, y + half), pt(x0, y + half)]
            tip = [pt(x1 - head, y - wing), pt(x1, y), pt(x1 - head, y + wing)]
            cap = pt(x0, y)
        else:
            shaft = [pt(x1, y - half), pt(x0 + head - 4, y - half), pt(x0 + head - 4, y + half), pt(x1, y + half)]
            tip = [pt(x0 + head, y - wing), pt(x0, y), pt(x0 + head, y + wing)]
            cap = pt(x1, y)
        d.polygon(shaft, fill=WHITE)
        d.polygon(tip, fill=WHITE)
        r = half * s
        d.ellipse([cap[0] - r, cap[1] - r, cap[0] + r, cap[1] + r], fill=WHITE)

    arrow(372, True)
    arrow(652, False)
    return img.resize((size, size), Image.LANCZOS)


def main():
    win = os.path.join(ROOT, "apps/windows/src-tauri/icons")
    draw(256).save(os.path.join(win, "icon.ico"), sizes=[(n, n) for n in (16, 20, 24, 32, 40, 48, 64, 128, 256)])
    draw(512).save(os.path.join(win, "icon.png"))
    if sys.platform == "darwin":
        with tempfile.TemporaryDirectory() as tmp:
            iconset = os.path.join(tmp, "AppIcon.iconset")
            os.mkdir(iconset)
            for n in (16, 32, 128, 256, 512):
                draw(n, 0.09).save(os.path.join(iconset, f"icon_{n}x{n}.png"))
                draw(n * 2, 0.09).save(os.path.join(iconset, f"icon_{n}x{n}@2x.png"))
            subprocess.run(["iconutil", "-c", "icns", iconset, "-o", os.path.join(ROOT, "apps/mac/Nearby/AppIcon.icns")], check=True)
    print("icons written")


if __name__ == "__main__":
    main()
