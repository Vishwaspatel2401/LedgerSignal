import { useEffect, useRef, useState } from "react";
import * as d3 from "d3";
import { api, type TransactionRow } from "../api";

const COLOR: Record<string, string> = {
  LOW: "#15803d",
  MEDIUM: "#b45309",
  HIGH: "#b91c1c",
};

export function RiskTrends() {
  const svgRef = useRef<SVGSVGElement>(null);
  const [rows, setRows] = useState<TransactionRow[]>([]);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    api.transactions(200).then(setRows).catch((e) => setError(String(e)));
  }, []);

  useEffect(() => {
    if (!svgRef.current) return;

    const svg = d3.select(svgRef.current);
    svg.selectAll("*").remove();

    const width = 720;
    const height = 320;
    const margin = { top: 16, right: 90, bottom: 30, left: 40 };

    const points = rows.filter((r) => r.ratio_to_average !== null);

    const x = d3
      .scaleTime()
      .domain(d3.extent(rows, (r) => new Date(r.transaction_date)) as [Date, Date])
      .range([margin.left, width - margin.right]);

    const y = d3
      .scaleLinear()
      .domain([0, Math.max(8, d3.max(points, (r) => r.ratio_to_average!) ?? 8)])
      .range([height - margin.bottom, margin.top]);

    svg.attr("viewBox", `0 0 ${width} ${height}`);

    svg
      .append("g")
      .attr("transform", `translate(0,${height - margin.bottom})`)
      .call(d3.axisBottom(x).ticks(5))
      .attr("font-size", 11)
      .attr("color", "var(--ink-3)");

    svg
      .append("g")
      .attr("transform", `translate(${margin.left},0)`)
      .call(d3.axisLeft(y).ticks(5))
      .attr("font-size", 11)
      .attr("color", "var(--ink-3)");

    // The two real thresholds from risk_engine.py, not arbitrary lines.
    const thresholds = [
      { value: 3, label: "3x — medium" },
      { value: 5, label: "5x — high" },
    ];
    thresholds.forEach((t) => {
      svg
        .append("line")
        .attr("x1", margin.left)
        .attr("x2", width - margin.right)
        .attr("y1", y(t.value))
        .attr("y2", y(t.value))
        .attr("stroke", "var(--border-strong)")
        .attr("stroke-dasharray", "3,3");
      svg
        .append("text")
        .attr("x", width - margin.right + 8)
        .attr("y", y(t.value) + 4)
        .attr("font-size", 11)
        .attr("fill", "var(--ink-3)")
        .text(t.label);
    });

    svg
      .selectAll("circle")
      .data(points)
      .join("circle")
      .attr("cx", (r) => x(new Date(r.transaction_date)))
      .attr("cy", (r) => y(r.ratio_to_average!))
      .attr("r", 5)
      .attr("fill", (r) => COLOR[r.risk_level ?? "LOW"])
      .attr("opacity", 0.85)
      .append("title")
      .text((r) => `${r.merchant_name}: ${r.ratio_to_average}x average`);
  }, [rows]);

  if (error) return <p className="error-text">Couldn't reach the backend — {error}</p>;

  const plotted = rows.filter((r) => r.ratio_to_average !== null).length;

  return (
    <div>
      <div className="page-header">
        <h1 className="page-title">Risk trends</h1>
      </div>
      <p className="muted" style={{ marginTop: -8, marginBottom: 14, fontSize: 12 }}>
        Every transaction whose flagged reason includes a size-vs-average ratio ({plotted} of{" "}
        {rows.length} loaded) — real dashed lines at 3x/5x, matching risk_engine.py's own
        thresholds.
      </p>
      <div className="card">
        <svg ref={svgRef} width="100%" style={{ display: "block" }} />
      </div>
    </div>
  );
}
