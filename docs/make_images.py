"""Images of the README, made from a real run in an empty folder."""
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import matplotlib
import matplotlib.pyplot as plt

from retail_lakehouse import session

DOCS = Path(__file__).parent
BLUE, GREY, INK, MUTED = "#2680e0", "#c3c7d0", "#1a1a1a", "#666666"
matplotlib.rcParams["font.family"] = ["Helvetica Neue", "Arial", "DejaVu Sans"]


def console(text, path):
    """Draw the console output, with the step names and the matching counts in colour."""
    background, white, blue, green = "#0d1117", "#e6edf3", "#6cb6ff", "#7ee787"
    lines = ["$ retail-lakehouse", "", *text.strip().splitlines()]
    width, height = max(map(len, lines)) + 4, len(lines) + 2
    figure = plt.figure(figsize=(width * 0.098, height * 0.225), facecolor=background)
    for number, line in enumerate(lines):
        pieces = [(0, line, white)]
        if step := re.match(r"\[\w+\]", line):
            pieces = [(0, step[0], blue), (step.end(), line[step.end():], white)]
        elif (count := re.search(r"([\d,]+)\s+([\d,]+)$", line)) and count[1] == count[2]:
            pieces = [(0, line[:count.start(2)], white), (count.start(2), count[2], green)]
        for column, piece, color in pieces:
            for place, letter in enumerate(piece, column + 2):      # one by one keeps the columns aligned
                figure.text(place / width, 1 - (number + 1.6) / height, letter, color=color,
                            family=["Menlo", "DejaVu Sans Mono"], fontsize=11.7, va="center_baseline")
    figure.savefig(path, dpi=170, facecolor=background)


def discounts(rows, path):
    figure, axis = plt.subplots(figsize=(9, 5.6))
    for number, row in enumerate(rows):
        for offset, value, color in ((-0.19, float(row.current_price_only), GREY), (0.19, float(row.with_history), BLUE)):
            axis.barh(number + offset, 100 * value, height=0.34, color=color)
            axis.text(100 * value + 0.07, number + offset, f"{value:.1%}", va="center", color=INK, fontsize=10.5)
    axis.set_yticks(range(len(rows)), [row.category for row in rows], fontsize=11.5, color=INK)
    axis.invert_yaxis()
    axis.set_xticks([])
    axis.tick_params(length=0)
    axis.spines[:].set_visible(False)
    left = 0.215
    figure.subplots_adjust(left=left, right=0.97, top=0.79, bottom=0.03)
    figure.text(left, 0.94, "The discount that never happened", fontsize=15, weight="bold", color=INK)
    figure.text(left, 0.895, "Discount over list price in 90 days of synthetic sales", fontsize=11.5, color=MUTED)
    for x, color, label in ((left, GREY, "Using today's price"), (left + 0.23, BLUE, "Using the price of the day (SCD2)")):
        figure.patches.append(plt.Rectangle((x, 0.828), 0.014, 0.022, color=color, transform=figure.transFigure))
        figure.text(x + 0.022, 0.839, label, fontsize=11, color=INK, va="center")
    figure.savefig(path, dpi=170, facecolor="white")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as root:
        run = subprocess.run([sys.executable, "-m", "retail_lakehouse.pipeline", "--root", root],
                             stdout=subprocess.PIPE, text=True, check=True)
        console(re.sub(r"^(?!\[|  ).*\n", "", run.stdout, flags=re.M), DOCS / "run.png")
        spark = session.get_spark()
        session.open_local(spark, root)
        query = (DOCS.parent / "sql" / "discount_with_price_history.sql").read_text()
        discounts(spark.sql(query).collect(), DOCS / "price-history.png")
        spark.stop()
