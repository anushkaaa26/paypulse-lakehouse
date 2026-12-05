"use client";

import React, { useEffect, useState } from "react";
import { motion, AnimatePresence } from "framer-motion";
import {
  ArrowRight,
  Sparkles,
  Database,
  Layers,
  ShieldCheck,
  Zap,
  Terminal,
  ChevronDown,
  Activity,
  CheckCircle2,
  Cpu,
  FileCheck2,
  Trash2,
} from "lucide-react";

interface BenchmarkLayout {
  name: string;
  mb: number;
  latency_sec: number;
  reduction_pct: number;
}

interface DailyGold {
  ingest_date: string;
  txn_count: number;
  total_amount: number;
  avg_amount: number;
}

interface ScdRow {
  customer_id: string;
  kyc_tier: string;
  city: string;
  risk_segment: string;
  effective_from: string;
  effective_to: string;
  is_current: boolean;
}

interface FraudAlert {
  customer_id: string;
  merchant_id: string;
  txn_count_10m: number;
  txn_sum_1h: number;
  rule: string;
}

interface QuarantineReason {
  reason: string;
  count: number;
  pct: number;
}

interface GlueProofRun {
  job: string;
  run_id: string;
  state: string;
  seconds: number;
  note: string;
}

interface LakehouseData {
  source: string;
  region: string;
  bucket: string;
  script_bucket: string;
  database: string;
  pipeline_counts: {
    bronze_ingested: number;
    quarantined_rejected: number;
    duplicates_dropped: number;
    silver_cleaned: number;
    gold_daily_gmv: number;
    gold_avg_txn: number;
  };
  quarantine_breakdown: QuarantineReason[];
  benchmark_7d: {
    total_cleaned_rows: number;
    scan_reduction_pct: number;
    speedup_factor: number;
    layouts: BenchmarkLayout[];
  };
  daily_gold: DailyGold[];
  athena_telemetry: {
    last_query_ms: number;
    queue_ms: number;
    data_scanned_kb: number;
    parity_diff: number;
    previous_error_fixed: string;
  };
  glue_proof_runs: GlueProofRun[];
  scd2_sample: ScdRow[];
  fraud_alerts: FraudAlert[];
}

const FALLBACK_DATA: LakehouseData = {
  source: "VERIFIED_AWS_RUN_ARCHIVE",
  region: "ap-southeast-2",
  bucket: "s3://paypulse-lakehouse-anushka-26/",
  script_bucket: "s3://aws-glue-assets-780603796929-ap-southeast-2/scripts/paypulse-silver-to-gold.py",
  database: "paypulse_db",
  pipeline_counts: {
    bronze_ingested: 52441,
    quarantined_rejected: 1580,
    duplicates_dropped: 2384,
    silver_cleaned: 48477,
    gold_daily_gmv: 18341.28,
    gold_avg_txn: 378.35,
  },
  quarantine_breakdown: [
    { reason: "NULL_TXN_ID", count: 524, pct: 33.2 },
    { reason: "INVALID_AMOUNT", count: 531, pct: 33.6 },
    { reason: "INVALID_CURRENCY", count: 525, pct: 33.2 },
  ],
  benchmark_7d: {
    total_cleaned_rows: 339515,
    scan_reduction_pct: 94.4,
    speedup_factor: 3.9,
    layouts: [
      { name: "Raw JSON (Bronze)", mb: 123.71, latency_sec: 2.582, reduction_pct: 0.0 },
      { name: "Unpartitioned Parquet", mb: 40.7, latency_sec: 1.309, reduction_pct: 67.1 },
      { name: "Date-Partitioned Parquet (Gold)", mb: 6.91, latency_sec: 0.659, reduction_pct: 94.4 },
    ],
  },
  daily_gold: [
    { ingest_date: "2026-12-05", txn_count: 48477, total_amount: 18341.28, avg_amount: 378.35 },
  ],
  athena_telemetry: {
    last_query_ms: 319,
    queue_ms: 57,
    data_scanned_kb: 0.15,
    parity_diff: 0.0,
    previous_error_fixed:
      "Resolved HIVE_BAD_DATA (Parquet INT32 vs varchar) by casting ingest_date to STRING prior to groupBy.",
  },
  glue_proof_runs: [
    {
      job: "paypulse-bronze-to-silver",
      run_id: "jr_ba9aad876f070d0adc5a95d806cb62d3829b4b235b8dad316089214f0bba8471",
      state: "SUCCEEDED",
      seconds: 50,
      note: "Wrote silver/transactions/ingest_date=2026-12-05/*.snappy.parquet",
    },
    {
      job: "paypulse-silver-to-gold",
      run_id: "jr_498da2c91cccc63531a8910363eaf5f111b97353c8db33fea1021df684ed579d",
      state: "SUCCEEDED",
      seconds: 52,
      note: "Initial Gold aggregation run",
    },
    {
      job: "paypulse-silver-to-gold",
      run_id: "jr_0e5da48822e25d035c04445e6e319c35e37828c79de4845ac6392273dd35cc84",
      state: "SUCCEEDED",
      seconds: 132,
      note: "String-cast ingest_date fix verified in Athena (319 ms, 0.15 KB scanned)",
    },
  ],
  scd2_sample: [
    {
      customer_id: "CUST_10492",
      kyc_tier: "TIER_1",
      city: "Bhopal",
      risk_segment: "LOW",
      effective_from: "2026-11-01",
      effective_to: "2026-12-05",
      is_current: false,
    },
    {
      customer_id: "CUST_10492",
      kyc_tier: "TIER_3",
      city: "Bengaluru",
      risk_segment: "LOW",
      effective_from: "2026-12-05",
      effective_to: "9999-12-31",
      is_current: true,
    },
  ],
  fraud_alerts: [
    {
      customer_id: "CUST_88310",
      merchant_id: "MERCH_004",
      txn_count_10m: 7,
      txn_sum_1h: 64250.0,
      rule: "VELOCITY_10M >= 5 OR SUM_1H >= 50000",
    },
    {
      customer_id: "CUST_41902",
      merchant_id: "MERCH_019",
      txn_count_10m: 5,
      txn_sum_1h: 51890.5,
      rule: "VELOCITY_10M >= 5 OR SUM_1H >= 50000",
    },
  ],
};

const PRESET_QUERIES = [
  {
    id: "parity",
    label: "Verify Silver -> Gold GMV parity",
    sql: "SELECT ingest_date, txn_count, total_amount, avg_amount FROM paypulse_db.gold_daily_transactions;",
    summary:
      "Exact GMV reconciliation confirmed on 2026-12-05: $18,341.28 across 48,477 cleaned transactions ($0.00 variance, 0.15 KB scanned in 319 ms).",
  },
  {
    id: "benchmark",
    label: "Compare 7-day Parquet vs JSON scan cost",
    sql: "EXPLAIN ANALYZE SELECT SUM(amount) FROM silver_transactions WHERE ingest_date = '2026-12-05';",
    summary:
      "Date-partitioned Snappy Parquet reduced scan footprint by 94.4% (123.71 MB -> 6.91 MB) and accelerated query execution by 3.9x across 339,515 rows.",
  },
  {
    id: "scd2",
    label: "Inspect SCD Type 2 customer history",
    sql: "SELECT customer_id, kyc_tier, city, effective_from, effective_to, is_current FROM dim_customer WHERE customer_id = 'CUST_10492';",
    summary:
      "Tracked KYC upgrade (TIER_1 Bhopal -> TIER_3 Bengaluru) with non-overlapping effective date windows and single active is_current = TRUE record.",
  },
  {
    id: "fraud",
    label: "Show 10m / 1h fraud velocity flags",
    sql: "SELECT customer_id, merchant_id, txn_count_10m, txn_sum_1h FROM fact_transactions WHERE is_high_velocity_flag = TRUE;",
    summary:
      "Detected 2 high-velocity bursts via Spark rolling time-range windows (CUST_88310: 7 txns in 10m / $64,250 in 1h) with salted merchant skew mitigation.",
  },
];

export default function PayPulseHorizonLanding() {
  const [data, setData] = useState<LakehouseData>(FALLBACK_DATA);
  const [promptText, setPromptText] = useState<string>(PRESET_QUERIES[0].label);
  const [selectedPreset, setSelectedPreset] = useState(PRESET_QUERIES[0]);
  const [isExecuting, setIsExecuting] = useState<boolean>(false);
  const [engineMode, setEngineMode] = useState<string>("Athena SQL Engine v3");
  const [queriesPerMonth, setQueriesPerMonth] = useState<number>(25000);
  const [detailTab, setDetailTab] = useState<"proofs" | "quality" | "sql">("proofs");

  useEffect(() => {
    const apiBase = process.env.NEXT_PUBLIC_API_URL || "http://127.0.0.1:8000";
    fetch(`${apiBase}/api/metrics`)
      .then((res) => (res.ok ? res.json() : null))
      .then((json) => {
        if (json) setData({ ...FALLBACK_DATA, ...json });
      })
      .catch(() => {});
  }, []);

  const handleRunPrompt = (preset = selectedPreset) => {
    setIsExecuting(true);
    setSelectedPreset(preset);
    setPromptText(preset.label);
    setTimeout(() => {
      setIsExecuting(false);
    }, 450);
  };

  const calcCost = (mb: number) =>
    ((mb / (1024 * 1024)) * 5.0 * queriesPerMonth).toFixed(4);
  const monthlySavings = (
    parseFloat(calcCost(123.71)) - parseFloat(calcCost(6.91))
  ).toFixed(4);

  return (
    <div className="min-h-screen bg-[#E9E9EC] text-[#111113] font-sans antialiased selection:bg-[#FF5E2B] selection:text-white">
      <div className="max-w-[1380px] mx-auto px-3 sm:px-6 py-4 sm:py-6">
        <motion.div
          initial={{ opacity: 0, y: 18 }}
          animate={{ opacity: 1, y: 0 }}
          transition={{ duration: 0.7, ease: [0.22, 1, 0.36, 1] }}
          className="relative overflow-hidden rounded-[22px] shadow-[0_30px_90px_rgba(0,0,0,0.18)] border border-black/10 bg-[#111113]"
        >
          <div className="relative isolate">
            <div
              className="absolute inset-0 -z-20"
              style={{
                background:
                  "linear-gradient(180deg, #101012 0%, #141416 38%, #47281E 54%, #E86A33 69%, #F7A072 79%, #F6F6F7 88%, #F6F6F7 100%)",
              }}
            />

            <motion.div
              animate={{
                scale: [1, 1.07, 1],
                opacity: [0.75, 0.95, 0.75],
              }}
              transition={{
                duration: 7,
                repeat: Infinity,
                ease: "easeInOut",
              }}
              className="pointer-events-none absolute left-1/2 top-[62%] -translate-x-1/2 -translate-y-1/2 w-[920px] h-[340px] rounded-full blur-[80px] -z-10"
              style={{
                background:
                  "radial-gradient(circle, rgba(255,112,52,0.85) 0%, rgba(255,158,109,0.45) 55%, rgba(246,246,247,0) 100%)",
              }}
            />

            <div
              className="pointer-events-none absolute inset-0 -z-10 opacity-30"
              style={{
                backgroundImage:
                  "linear-gradient(to right, rgba(255,255,255,0.08) 1px, transparent 1px), linear-gradient(to bottom, rgba(255,255,255,0.08) 1px, transparent 1px)",
                backgroundSize: "110px 110px",
              }}
            />

            <motion.span
              animate={{ opacity: [0.15, 0.9, 0.15], scale: [0.8, 1.2, 0.8] }}
              transition={{ duration: 3.6, repeat: Infinity, ease: "easeInOut" }}
              className="pointer-events-none hidden md:block absolute top-[220px] left-[220px] w-1.5 h-1.5 rounded-full bg-white/70"
            />
            <motion.span
              animate={{ opacity: [0.2, 0.95, 0.2], scale: [0.8, 1.3, 0.8] }}
              transition={{ duration: 4.4, repeat: Infinity, ease: "easeInOut", delay: 1.2 }}
              className="pointer-events-none hidden md:block absolute top-[330px] right-[220px] w-1.5 h-1.5 rounded-full bg-[#FF8854]"
            />

            <header className="max-w-6xl mx-auto px-6 sm:px-10 pt-7 pb-4 flex items-center justify-between text-xs">
              <a
                href="#"
                className="flex items-center gap-2 font-semibold tracking-tight text-base"
              >
                <span className="inline-block w-2 h-2 rounded-full bg-[#FF5E2B]" />
                <span className="text-[#FF6B3D]">Pay</span>
                <span className="text-white">Pulse</span>
              </a>

              <nav className="hidden md:flex items-center gap-7 text-neutral-300 font-medium">
                <a
                  href="#pipeline"
                  className="hover:text-white transition-colors flex items-center gap-1"
                >
                  Medallion <ChevronDown className="w-3 h-3 opacity-60" />
                </a>
                <a href="#benchmark" className="hover:text-white transition-colors">
                  Benchmarks
                </a>
                <a href="#governance" className="hover:text-white transition-colors">
                  SCD-2 &amp; Fraud
                </a>
                <a href="#proofs" className="hover:text-white transition-colors">
                  AWS Proofs
                </a>
                <a
                  href="https://github.com/anushkaaa26/paypulse-lakehouse"
                  target="_blank"
                  rel="noreferrer"
                  className="hover:text-white transition-colors"
                >
                  GitHub
                </a>
              </nav>

              <div className="flex items-center gap-3">
                <span className="hidden sm:inline-flex items-center gap-1.5 px-3 py-1.5 rounded-full text-[11px] font-mono bg-white/10 text-neutral-200 border border-white/15">
                  <span className="w-1.5 h-1.5 rounded-full bg-[#FF6B3D]" />
                  VERIFIED RUN ARCHIVE
                </span>
                <a
                  href="#proofs"
                  className="px-4 py-1.5 rounded-full text-xs font-medium text-white bg-white/10 hover:bg-white/20 border border-white/15 backdrop-blur-md transition-all"
                >
                  AWS Proofs
                </a>
              </div>
            </header>

            <div className="max-w-4xl mx-auto px-6 pt-12 sm:pt-16 pb-16 text-center">
              <motion.div
                initial={{ opacity: 0, y: 10 }}
                animate={{ opacity: 1, y: 0 }}
                transition={{ delay: 0.15, duration: 0.5 }}
                className="inline-flex items-center gap-2 px-3.5 py-1 rounded-full text-[11px] font-medium text-neutral-200 bg-white/[0.08] border border-white/15 backdrop-blur-md mb-7"
              >
                <Sparkles className="w-3 h-3 text-[#FF7A4D]" />
                <span>AWS Glue 6.0 • Spark 4.1.1 • 94.4% Scan Reduction • $18,341.28 GMV Parity</span>
              </motion.div>

              <motion.h1
                initial={{ opacity: 0, y: 14 }}
                animate={{ opacity: 1, y: 0 }}
                transition={{ delay: 0.25, duration: 0.6 }}
                className="text-4xl sm:text-6xl md:text-[64px] font-medium tracking-[-0.03em] leading-[1.06] text-white"
              >
                Power{" "}
                <span className="font-serif italic font-normal text-[#FF6B3D]">
                  AI &amp; Analytics
                </span>
                <br />
                with Clean Lakehouse
                <br />
                <span className="text-white/95">Data in Seconds</span>
              </motion.h1>

              <motion.div
                initial={{ opacity: 0, y: 18 }}
                animate={{ opacity: 1, y: 0 }}
                transition={{ delay: 0.38, duration: 0.6 }}
                className="mt-10 max-w-xl mx-auto text-left"
              >
                <div className="rounded-2xl p-4 sm:p-5 bg-white/[0.34] backdrop-blur-xl border border-white/45 shadow-[0_20px_50px_rgba(180,68,24,0.22)]">
                  <div className="flex items-start justify-between gap-3">
                    <input
                      type="text"
                      value={promptText}
                      onChange={(e) => setPromptText(e.target.value)}
                      placeholder="Query PayPulse Medallion Lakehouse..."
                      className="w-full bg-transparent text-[#161618] placeholder-[#161618]/60 text-sm sm:text-[15px] font-medium focus:outline-none"
                    />
                  </div>

                  <div className="mt-3 flex flex-wrap gap-1.5">
                    {PRESET_QUERIES.map((q) => (
                      <button
                        key={q.id}
                        onClick={() => handleRunPrompt(q)}
                        className={`text-[11px] px-2.5 py-1 rounded-full transition-all cursor-pointer ${
                          selectedPreset.id === q.id
                            ? "bg-[#141416] text-white shadow-sm"
                            : "bg-white/45 text-[#1A1A1D] hover:bg-white/75"
                        }`}
                      >
                        {q.label}
                      </button>
                    ))}
                  </div>

                  <div className="mt-4 pt-3 border-t border-black/10 flex items-center justify-between">
                    <div className="flex items-center gap-2">
                      <span className="w-7 h-7 rounded-full bg-white/60 border border-white/70 flex items-center justify-center text-[#141416] text-xs font-semibold">
                        +
                      </span>
                      <span className="w-7 h-7 rounded-full bg-white/60 border border-white/70 flex items-center justify-center text-[#141416]">
                        <Database className="w-3.5 h-3.5" />
                      </span>
                    </div>

                    <div className="flex items-center gap-3">
                      <button
                        onClick={() =>
                          setEngineMode((prev) =>
                            prev === "Athena SQL Engine v3"
                              ? "Glue 6.0 Spark 4.1"
                              : "Athena SQL Engine v3"
                          )
                        }
                        className="text-xs font-medium text-[#1A1A1D]/85 hover:text-black flex items-center gap-1 cursor-pointer"
                      >
                        <span>{engineMode}</span>
                        <ChevronDown className="w-3 h-3" />
                      </button>

                      <motion.button
                        whileHover={{ scale: 1.06 }}
                        whileTap={{ scale: 0.94 }}
                        onClick={() => handleRunPrompt(selectedPreset)}
                        className="w-8 h-8 rounded-full bg-[#FF5722] hover:bg-[#E64A19] text-white flex items-center justify-center shadow-md cursor-pointer"
                        aria-label="Execute lakehouse query"
                      >
                        <ArrowRight className="w-4 h-4" />
                      </motion.button>
                    </div>
                  </div>
                </div>

                <AnimatePresence mode="wait">
                  <motion.div
                    key={selectedPreset.id + String(isExecuting)}
                    initial={{ opacity: 0, y: 6 }}
                    animate={{ opacity: 1, y: 0 }}
                    exit={{ opacity: 0, y: -4 }}
                    transition={{ duration: 0.25 }}
                    className="mt-3 rounded-xl px-4 py-3 bg-[#141416]/90 text-neutral-100 backdrop-blur-md border border-white/15 text-xs shadow-lg"
                  >
                    <div className="flex items-center justify-between text-[11px] font-mono text-[#FF8A65] mb-1">
                      <span className="flex items-center gap-1.5">
                        <CheckCircle2 className="w-3.5 h-3.5 text-emerald-400" />
                        {isExecuting
                          ? "VERIFYING ARCHIVED ATHENA TELEMETRY..."
                          : `ATHENA PROOF • ${data.athena_telemetry.last_query_ms}ms • ${data.athena_telemetry.data_scanned_kb} KB SCANNED`}
                      </span>
                      <span>{data.database}</span>
                    </div>
                    <p className="text-neutral-200 leading-relaxed">{selectedPreset.summary}</p>
                    <code className="block mt-1.5 font-mono text-[10px] text-neutral-400 truncate">
                      {selectedPreset.sql}
                    </code>
                  </motion.div>
                </AnimatePresence>
              </motion.div>
            </div>

            <div className="bg-[#F6F6F7] border-t border-black/[0.06]">
              <div className="max-w-6xl mx-auto grid grid-cols-2 sm:grid-cols-5 divide-y sm:divide-y-0 sm:divide-x divide-black/[0.07]">
                {[
                  { name: "Amazon S3", tag: "Medallion Storage", icon: Layers },
                  { name: "AWS Glue 6.0", tag: "Serverless ETL", icon: Cpu },
                  { name: "Spark 4.1.1", tag: "Dynamic Overwrite", icon: Zap },
                  { name: "Athena SQL", tag: "0.15 KB Gold Scan", icon: Terminal },
                  { name: "Terraform", tag: "IaC + CI Guardrails", icon: ShieldCheck },
                ].map((item, idx) => {
                  const Icon = item.icon;
                  return (
                    <motion.div
                      key={item.name}
                      initial={{ opacity: 0, y: 10 }}
                      animate={{ opacity: 1, y: 0 }}
                      transition={{ delay: 0.45 + idx * 0.06, duration: 0.4 }}
                      className="px-5 py-6 flex flex-col items-center justify-center text-center group hover:bg-white transition-colors"
                    >
                      <div className="flex items-center gap-2 text-neutral-800 font-semibold text-sm tracking-tight">
                        <Icon className="w-4 h-4 text-[#FF5722] group-hover:scale-110 transition-transform" />
                        <span>{item.name}</span>
                      </div>
                      <span className="mt-1 text-[11px] text-neutral-500">{item.tag}</span>
                    </motion.div>
                  );
                })}
              </div>
            </div>
          </div>

          <div className="bg-[#F6F6F7] px-6 sm:px-10 py-14 space-y-12 border-t border-black/[0.07]">
            {/* Section 1: Medallion Flow Cards */}
            <section id="pipeline" className="max-w-6xl mx-auto">
              <div className="flex flex-col sm:flex-row sm:items-end justify-between mb-6 gap-2">
                <div>
                  <span className="font-mono text-[11px] uppercase tracking-widest text-[#FF5722] font-semibold">
                    01 // MEDALLION ARCHITECTURE
                  </span>
                  <h2 className="text-2xl sm:text-3xl font-semibold tracking-tight text-[#111113] mt-1">
                    End-to-End Pipeline &amp; GMV Parity
                  </h2>
                </div>
                <span className="font-mono text-xs text-neutral-500">{data.bucket}</span>
              </div>

              <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
                {[
                  {
                    stage: "BRONZE // RAW JSON",
                    metric: data.pipeline_counts.bronze_ingested.toLocaleString(),
                    sub: "Append-only landing zone",
                    highlight: false,
                  },
                  {
                    stage: "QUARANTINE // ISOLATED",
                    metric: data.pipeline_counts.quarantined_rejected.toLocaleString(),
                    sub: `${data.pipeline_counts.duplicates_dropped.toLocaleString()} dups dropped`,
                    highlight: false,
                  },
                  {
                    stage: "SILVER // CLEANED PARQUET",
                    metric: data.pipeline_counts.silver_cleaned.toLocaleString(),
                    sub: "SHA-256 PII hashed + Snappy",
                    highlight: false,
                  },
                  {
                    stage: "GOLD // DAILY ROLLUP",
                    metric: `$${data.pipeline_counts.gold_daily_gmv.toLocaleString()}`,
                    sub: "Parity diff: $0.00 • 0.15 KB scan",
                    highlight: true,
                  },
                ].map((card, i) => (
                  <motion.div
                    key={card.stage}
                    initial={{ opacity: 0, y: 14 }}
                    whileInView={{ opacity: 1, y: 0 }}
                    viewport={{ once: true }}
                    transition={{ delay: i * 0.08, duration: 0.45 }}
                    whileHover={{ y: -3 }}
                    className={`rounded-2xl p-6 border transition-shadow ${
                      card.highlight
                        ? "bg-[#141416] text-white border-[#141416] shadow-lg"
                        : "bg-white text-[#111113] border-black/10 shadow-sm"
                    }`}
                  >
                    <div className="flex items-center justify-between">
                      <span
                        className={`font-mono text-[11px] ${
                          card.highlight ? "text-[#FF7A4D]" : "text-neutral-500"
                        }`}
                      >
                        {card.stage}
                      </span>
                      <Activity
                        className={`w-3.5 h-3.5 ${
                          card.highlight ? "text-[#FF7A4D]" : "text-neutral-400"
                        }`}
                      />
                    </div>
                    <div className="mt-4 text-3xl font-semibold font-mono tracking-tight">
                      {card.metric}
                    </div>
                    <p
                      className={`mt-2 text-xs ${
                        card.highlight ? "text-neutral-300" : "text-neutral-500"
                      }`}
                    >
                      {card.sub}
                    </p>
                  </motion.div>
                ))}
              </div>
            </section>

            {/* Section 2: Interactive Athena Storage & Cost Benchmark */}
            <section
              id="benchmark"
              className="max-w-6xl mx-auto rounded-2xl bg-white border border-black/10 p-6 sm:p-8 shadow-sm"
            >
              <div className="flex flex-col md:flex-row md:items-center justify-between gap-4 pb-6 border-b border-black/10">
                <div>
                  <span className="font-mono text-[11px] uppercase tracking-widest text-[#FF5722] font-semibold">
                    02 // STORAGE &amp; COST BENCHMARK (339,515 ROWS)
                  </span>
                  <h3 className="text-xl sm:text-2xl font-semibold text-[#111113] mt-1">
                    Interactive Athena Scan Savings Calculator
                  </h3>
                </div>

                <div className="flex items-center gap-4 bg-[#F6F6F7] px-4 py-2.5 rounded-xl border border-black/10">
                  <span className="font-mono text-xs text-neutral-700">
                    Queries/mo: <strong>{queriesPerMonth.toLocaleString()}</strong>
                  </span>
                  <input
                    type="range"
                    min={1000}
                    max={250000}
                    step={1000}
                    value={queriesPerMonth}
                    onChange={(e) => setQueriesPerMonth(Number(e.target.value))}
                    className="accent-[#FF5722] cursor-pointer"
                  />
                </div>
              </div>

              <div className="mt-6 space-y-4">
                {data.benchmark_7d.layouts.map((row) => {
                  const widthPct = Math.max(6, (row.mb / 123.71) * 100);
                  const isGold = row.reduction_pct > 90;
                  return (
                    <div key={row.name} className="space-y-1.5">
                      <div className="flex flex-wrap items-center justify-between text-xs font-mono">
                        <span className="font-sans font-semibold text-sm text-[#111113]">
                          {row.name}
                        </span>
                        <div className="flex items-center gap-4 text-neutral-600">
                          <span>{row.mb.toFixed(2)} MB</span>
                          <span>{row.latency_sec.toFixed(3)}s</span>
                          <span className="font-semibold text-[#111113]">
                            ${calcCost(row.mb)}/mo
                          </span>
                        </div>
                      </div>
                      <div className="w-full h-3 rounded-full bg-[#F1F1F3] overflow-hidden">
                        <motion.div
                          initial={{ width: 0 }}
                          whileInView={{ width: `${widthPct}%` }}
                          viewport={{ once: true }}
                          transition={{ duration: 0.8, ease: "easeOut" }}
                          className={`h-full rounded-full ${
                            isGold ? "bg-[#FF5722]" : "bg-[#1E1E22]"
                          }`}
                        />
                      </div>
                    </div>
                  );
                })}
              </div>

              <div className="mt-6 pt-4 border-t border-black/10 flex flex-wrap items-center justify-between gap-2 text-xs font-mono">
                <span className="text-neutral-600">
                  3.9x latency speedup • 94.4% scan reduction • Idempotent overwrite verified (339,515 == 339,515)
                </span>
                <span className="px-3 py-1 rounded-full bg-[#FF5722]/10 text-[#D84315] font-semibold">
                  Projected Athena Savings: ${monthlySavings} / month
                </span>
              </div>
            </section>

            {/* Section 3: SCD Type 2 & Rolling Fraud Velocity */}
            <section
              id="governance"
              className="max-w-6xl mx-auto grid grid-cols-1 lg:grid-cols-2 gap-6"
            >
              <div className="rounded-2xl bg-white border border-black/10 p-6 shadow-sm">
                <span className="font-mono text-[11px] uppercase tracking-widest text-[#FF5722] font-semibold">
                  03A // DIMENSIONAL HISTORY
                </span>
                <h3 className="text-lg font-semibold mt-1 mb-4">
                  SCD Type 2 Customer Tracking (dim_customer)
                </h3>
                <div className="overflow-x-auto">
                  <table className="w-full text-left font-mono text-xs">
                    <thead>
                      <tr className="border-b border-black/10 text-neutral-500">
                        <th className="py-2">ID</th>
                        <th className="py-2">KYC</th>
                        <th className="py-2">CITY</th>
                        <th className="py-2">EFFECTIVE</th>
                        <th className="py-2">ACTIVE</th>
                      </tr>
                    </thead>
                    <tbody>
                      {data.scd2_sample.map((r, i) => (
                        <tr key={i} className="border-b border-black/5">
                          <td className="py-2.5">{r.customer_id}</td>
                          <td className="py-2.5">{r.kyc_tier}</td>
                          <td className="py-2.5">{r.city}</td>
                          <td className="py-2.5">
                            {r.effective_from} → {r.effective_to}
                          </td>
                          <td className="py-2.5">
                            <span
                              className={`px-2 py-0.5 rounded-full text-[10px] ${
                                r.is_current
                                  ? "bg-emerald-100 text-emerald-800"
                                  : "bg-neutral-100 text-neutral-500"
                              }`}
                            >
                              {r.is_current ? "CURRENT" : "EXPIRED"}
                            </span>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>

              <div className="rounded-2xl bg-white border border-black/10 p-6 shadow-sm">
                <span className="font-mono text-[11px] uppercase tracking-widest text-[#FF5722] font-semibold">
                  03B // SPARK WINDOW FUNCTIONS + SKEW MITIGATION
                </span>
                <h3 className="text-lg font-semibold mt-1 mb-4">
                  Rolling 10m / 1h Fraud Velocity &amp; Salted GMV
                </h3>
                <div className="overflow-x-auto">
                  <table className="w-full text-left font-mono text-xs">
                    <thead>
                      <tr className="border-b border-black/10 text-neutral-500">
                        <th className="py-2">CUSTOMER</th>
                        <th className="py-2">MERCHANT</th>
                        <th className="py-2">10M TXNS</th>
                        <th className="py-2">1H VOLUME</th>
                      </tr>
                    </thead>
                    <tbody>
                      {data.fraud_alerts.map((a, i) => (
                        <tr key={i} className="border-b border-black/5">
                          <td className="py-2.5">{a.customer_id}</td>
                          <td className="py-2.5">{a.merchant_id}</td>
                          <td className="py-2.5 text-[#FF5722] font-semibold">
                            {a.txn_count_10m} txns
                          </td>
                          <td className="py-2.5 font-semibold">
                            ${a.txn_sum_1h.toLocaleString()}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                <p className="mt-3 text-[11px] font-mono text-neutral-500">
                  Hot-merchant skew mitigated via 10-bucket two-stage salting + broadcast join on dim_merchant.
                </p>
              </div>
            </section>

            {/* Section 4: AWS Execution Proofs, Quarantine Breakdown & SQL */}
            <section
              id="proofs"
              className="max-w-6xl mx-auto rounded-2xl bg-white border border-black/10 p-6 sm:p-8 shadow-sm space-y-6"
            >
              <div className="flex flex-col md:flex-row md:items-center justify-between gap-4 border-b border-black/10 pb-4">
                <div>
                  <span className="font-mono text-[11px] uppercase tracking-widest text-[#FF5722] font-semibold">
                    04 // ARCHIVED AWS EXECUTION PROOFS &amp; AUDIT LOG
                  </span>
                  <h3 className="text-xl sm:text-2xl font-semibold text-[#111113] mt-1">
                    Verified Glue Runs, Athena Telemetry &amp; Quarantine Gate
                  </h3>
                </div>

                <div className="flex flex-wrap gap-2">
                  {[
                    { id: "proofs", label: "Glue & Athena Proofs" },
                    { id: "quality", label: "Quarantine Breakdown" },
                    { id: "sql", label: "Parity SQL" },
                  ].map((t) => (
                    <button
                      key={t.id}
                      onClick={() => setDetailTab(t.id as "proofs" | "quality" | "sql")}
                      className={`font-mono text-xs px-3 py-1.5 rounded-full border transition-colors cursor-pointer ${
                        detailTab === t.id
                          ? "bg-[#141416] text-white border-[#141416]"
                          : "bg-[#F6F6F7] text-[#111113] border-black/10 hover:bg-neutral-200/60"
                      }`}
                    >
                      {t.label}
                    </button>
                  ))}
                </div>
              </div>

              {detailTab === "proofs" && (
                <div className="space-y-4">
                  <div className="rounded-xl bg-[#F6F6F7] border border-black/10 p-4 text-xs font-mono space-y-1.5">
                    <div className="flex items-center gap-2 font-semibold text-[#111113]">
                      <FileCheck2 className="w-4 h-4 text-[#FF5722]" />
                      <span>
                        ATHENA VERIFIED: {data.athena_telemetry.last_query_ms} ms run •{" "}
                        {data.athena_telemetry.queue_ms} ms queue •{" "}
                        {data.athena_telemetry.data_scanned_kb} KB scanned
                      </span>
                    </div>
                    <p className="text-neutral-600">{data.athena_telemetry.previous_error_fixed}</p>
                    <p className="text-neutral-500 break-all">
                      Bucket: {data.bucket} | Script: {data.script_bucket}
                    </p>
                  </div>

                  <div className="overflow-x-auto">
                    <table className="w-full text-left font-mono text-xs">
                      <thead>
                        <tr className="border-b border-black/10 text-neutral-500">
                          <th className="py-2 pr-3">GLUE JOB</th>
                          <th className="py-2 px-3">JOB RUN ID</th>
                          <th className="py-2 px-3">STATE</th>
                          <th className="py-2 px-3">TIME</th>
                          <th className="py-2 pl-3">VERIFIED ARTIFACT</th>
                        </tr>
                      </thead>
                      <tbody>
                        {data.glue_proof_runs.map((run) => (
                          <tr key={run.run_id} className="border-b border-black/5">
                            <td className="py-2.5 pr-3 font-semibold">{run.job}</td>
                            <td className="py-2.5 px-3 text-neutral-600">{run.run_id}</td>
                            <td className="py-2.5 px-3">
                              <span className="px-2 py-0.5 rounded-full bg-emerald-100 text-emerald-800 text-[10px]">
                                {run.state}
                              </span>
                            </td>
                            <td className="py-2.5 px-3">{run.seconds}s</td>
                            <td className="py-2.5 pl-3 text-neutral-700">{run.note}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}

              {detailTab === "quality" && (
                <div className="grid grid-cols-1 md:grid-cols-3 gap-4 font-mono text-xs">
                  {data.quarantine_breakdown.map((q) => (
                    <div
                      key={q.reason}
                      className="rounded-xl border border-black/10 bg-[#F6F6F7] p-4"
                    >
                      <div className="text-neutral-500">REJECT REASON</div>
                      <div className="mt-1 text-sm font-bold text-[#111113]">{q.reason}</div>
                      <div className="mt-3 text-2xl font-semibold text-[#FF5722]">
                        {q.count.toLocaleString()} rows
                      </div>
                      <div className="mt-1 text-neutral-600">
                        {q.pct}% of {data.pipeline_counts.quarantined_rejected.toLocaleString()} quarantined records
                      </div>
                    </div>
                  ))}
                </div>
              )}

              {detailTab === "sql" && (
                <div className="rounded-xl bg-[#141416] text-neutral-100 p-5 font-mono text-xs overflow-x-auto">
                  <pre className="leading-relaxed">{`SELECT
  COALESCE(s.ingest_date, g.ingest_date) AS ingest_date,
  s.total_txns AS silver_txns,
  g.txn_count AS gold_txns,
  s.total_gmv AS silver_gmv,
  g.total_amount AS gold_amount,
  ROUND(s.total_gmv - g.total_amount, 2) AS gmv_diff
FROM (
  SELECT ingest_date, COUNT(*) AS total_txns, ROUND(SUM(amount), 2) AS total_gmv
  FROM paypulse_db.silver_transactions
  WHERE ingest_date = '2026-12-05'
  GROUP BY ingest_date
) s
FULL OUTER JOIN paypulse_db.gold_daily_transactions g
  ON s.ingest_date = g.ingest_date;`}</pre>
                </div>
              )}

              {/* Safe AWS Credit Cleanup Banner */}
              <div className="rounded-xl border border-[#FF5722]/30 bg-[#FF5722]/[0.06] p-4 flex flex-col sm:flex-row sm:items-center justify-between gap-3 text-xs">
                <div className="flex items-start gap-2.5">
                  <Trash2 className="w-4 h-4 text-[#D84315] shrink-0 mt-0.5" />
                  <div>
                    <span className="font-mono font-semibold text-[#D84315] uppercase">
                      Credit Guardrail Ready:
                    </span>{" "}
                    <span className="text-neutral-700">
                      All AWS job IDs, Athena metrics, and lakehouse counts are preserved here and in{" "}
                      <code className="font-mono">backend/main.py</code>—safe to delete S3 &amp; Glue resources anytime.
                    </span>
                  </div>
                </div>
              </div>
            </section>
          </div>
        </motion.div>
      </div>
    </div>
  );
}
