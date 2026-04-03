'use client'

import { useEffect, useState, useCallback } from 'react'

interface EconomicsData {
    window_hours: number
    total_scored: number
    fraud_detected: number
    manual_review_queue: number
    metrics: {
        approval_rate: number
        false_positive_rate: number
        manual_review_rate: number
    }
    economics: {
        fraud_loss_prevented_usd: number
        review_cost_usd: number
        net_value_usd: number
        cost_per_fraud_caught: number
    }
}

const fmt = (n: number, decimals = 2) =>
    n.toLocaleString('en-US', { minimumFractionDigits: decimals, maximumFractionDigits: decimals })

const fmtPct = (n: number) => `${(n * 100).toFixed(2)}%`

const fmtUSD = (n: number) =>
    n.toLocaleString('en-US', { style: 'currency', currency: 'USD' })

// Risk/color helpers
const pctColor = (val: number, low: number, high: number): string => {
    if (val <= low) return '#22c55e'
    if (val <= high) return '#f59e0b'
    return '#ef4444'
}

export default function EconomicsPage() {
    const [data, setData] = useState<EconomicsData | null>(null)
    const [loading, setLoading] = useState(true)
    const [error, setError] = useState('')
    // Cost model threshold slider (0.0 → 1.0, represents anomaly threshold)
    const [thresholdShift, setThresholdShift] = useState(0)

    const load = useCallback(async () => {
        try {
            const r = await fetch('/api/economics')
            if (!r.ok) throw new Error(`HTTP ${r.status}`)
            setData(await r.json())
            setError('')
        } catch (e: any) {
            setError(e.message)
        } finally {
            setLoading(false)
        }
    }, [])

    useEffect(() => { load(); const t = setInterval(load, 30_000); return () => clearInterval(t) }, [load])

    // Simulated cost impact of threshold shift
    const simulatedFPR = data
        ? Math.max(0, data.metrics.false_positive_rate * (1 - thresholdShift / 200))
        : 0
    const simulatedReviewRate = data
        ? Math.max(0, data.metrics.manual_review_rate * (1 + thresholdShift / 100))
        : 0
    const simulatedReviewCost = data
        ? (data.total_scored * simulatedReviewRate * 8)
        : 0
    const netDelta = data
        ? (data.economics.net_value_usd - simulatedReviewCost + data.economics.review_cost_usd)
        : 0

    if (loading) return (
        <div style={styles.center}>
            <div style={styles.spinner} />
            <p style={{ color: '#94a3b8', marginTop: 16 }}>Loading economics data…</p>
        </div>
    )

    if (error) return (
        <div style={styles.center}>
            <p style={{ color: '#ef4444' }}>⚠ {error}</p>
        </div>
    )

    if (!data) return null

    return (
        <main style={styles.page}>
            {/* Header */}
            <div style={styles.header}>
                <div>
                    <h1 style={styles.h1}>Fraud Economics</h1>
                    <p style={styles.subtitle}>24h window · {data.total_scored.toLocaleString()} transactions scored</p>
                </div>
                <button onClick={load} style={styles.refreshBtn}>↻ Refresh</button>
            </div>

            {/* KPI Row */}
            <div style={styles.grid4}>
                <KPICard
                    label="Fraud Loss Prevented"
                    value={fmtUSD(data.economics.fraud_loss_prevented_usd)}
                    sub={`${data.fraud_detected} fraud cases blocked`}
                    accent="#22c55e"
                />
                <KPICard
                    label="Review Cost"
                    value={fmtUSD(data.economics.review_cost_usd)}
                    sub={`${data.manual_review_queue.toLocaleString()} cases · $8/case avg`}
                    accent="#f59e0b"
                />
                <KPICard
                    label="Net Value"
                    value={fmtUSD(data.economics.net_value_usd)}
                    sub="Prevented − Review cost"
                    accent={data.economics.net_value_usd > 0 ? '#22c55e' : '#ef4444'}
                />
                <KPICard
                    label="Cost Per Fraud Caught"
                    value={fmtUSD(data.economics.cost_per_fraud_caught)}
                    sub="Review cost / fraud detected"
                    accent="#6366f1"
                />
            </div>

            {/* Metrics Row */}
            <div style={styles.grid3}>
                <MetricBar
                    label="Approval Rate"
                    value={data.metrics.approval_rate}
                    good={0.95} warn={0.90}
                    invert
                />
                <MetricBar
                    label="False Positive Rate"
                    value={data.metrics.false_positive_rate}
                    good={0.05} warn={0.12}
                />
                <MetricBar
                    label="Manual Review Rate"
                    value={data.metrics.manual_review_rate}
                    good={0.08} warn={0.15}
                />
            </div>

            {/* Threshold Cost Model */}
            <div style={styles.card}>
                <h2 style={styles.h2}>Threshold Tuning — Cost Simulator</h2>
                <p style={styles.muted}>
                    Drag the slider to simulate the economic impact of tightening or loosening
                    the anomaly threshold. Changes here are read-only; apply via
                    <code style={styles.code}> POST /admin/risk-mode</code>.
                </p>
                <div style={styles.sliderRow}>
                    <span style={styles.sliderLabel}>Looser (fewer alerts)</span>
                    <input
                        type="range" min={-50} max={50} value={thresholdShift}
                        onChange={e => setThresholdShift(Number(e.target.value))}
                        style={styles.slider}
                    />
                    <span style={styles.sliderLabel}>Stricter (more alerts)</span>
                </div>
                <p style={{ textAlign: 'center', color: '#94a3b8', fontSize: 13 }}>
                    Shift: {thresholdShift > 0 ? '+' : ''}{thresholdShift}%
                </p>
                <div style={styles.grid3}>
                    <SimKPI label="Simulated FPR" value={fmtPct(simulatedFPR)} delta={simulatedFPR - data.metrics.false_positive_rate} invert />
                    <SimKPI label="Simulated Review Rate" value={fmtPct(simulatedReviewRate)} delta={simulatedReviewRate - data.metrics.manual_review_rate} invert />
                    <SimKPI label="Simulated Net Value" value={fmtUSD(netDelta)} delta={netDelta - data.economics.net_value_usd} />
                </div>
            </div>
        </main>
    )
}

// ── Sub-components ───────────────────────────────────────────────────────────

function KPICard({ label, value, sub, accent }: { label: string; value: string; sub: string; accent: string }) {
    return (
        <div style={{ ...styles.card, borderTop: `3px solid ${accent}` }}>
            <p style={styles.kpiLabel}>{label}</p>
            <p style={{ ...styles.kpiValue, color: accent }}>{value}</p>
            <p style={styles.muted}>{sub}</p>
        </div>
    )
}

function MetricBar({ label, value, good, warn, invert = false }: {
    label: string; value: number; good: number; warn: number; invert?: boolean
}) {
    const pct = Math.round(value * 100)
    const color = invert
        ? (value >= good ? '#22c55e' : value >= warn ? '#f59e0b' : '#ef4444')
        : (value <= good ? '#22c55e' : value <= warn ? '#f59e0b' : '#ef4444')
    return (
        <div style={styles.card}>
            <p style={styles.kpiLabel}>{label}</p>
            <p style={{ ...styles.kpiValue, color }}>{fmtPct(value)}</p>
            <div style={styles.barBg}>
                <div style={{ ...styles.barFill, width: `${Math.min(pct, 100)}%`, background: color }} />
            </div>
        </div>
    )
}

function SimKPI({ label, value, delta, invert = false }: {
    label: string; value: string; delta: number; invert?: boolean
}) {
    const isPositive = invert ? delta < 0 : delta > 0
    const arrow = delta === 0 ? '→' : delta > 0 ? '↑' : '↓'
    const color = delta === 0 ? '#94a3b8' : isPositive ? '#22c55e' : '#ef4444'
    return (
        <div style={{ ...styles.card, background: '#1e293b' }}>
            <p style={styles.kpiLabel}>{label}</p>
            <p style={{ ...styles.kpiValue, fontSize: 20 }}>{value}</p>
            <p style={{ color, fontSize: 12 }}>{arrow} {delta !== 0 ? (delta > 0 ? '+' : '') + fmt(Math.abs(delta * 100), 2) + '%' : 'no change'}</p>
        </div>
    )
}

// ── Styles ───────────────────────────────────────────────────────────────────

const styles: Record<string, React.CSSProperties> = {
    page: { padding: '32px', maxWidth: 1200, margin: '0 auto', color: '#e2e8f0' },
    header: { display: 'flex', justifyContent: 'space-between', alignItems: 'flex-end', marginBottom: 32 },
    h1: { fontSize: 28, fontWeight: 700, margin: 0, color: '#f1f5f9' },
    h2: { fontSize: 18, fontWeight: 600, margin: '0 0 8px', color: '#f1f5f9' },
    subtitle: { color: '#94a3b8', fontSize: 14, margin: '4px 0 0' },
    grid4: { display: 'grid', gridTemplateColumns: 'repeat(4,1fr)', gap: 16, marginBottom: 24 },
    grid3: { display: 'grid', gridTemplateColumns: 'repeat(3,1fr)', gap: 16, marginBottom: 24 },
    card: { background: '#0f172a', border: '1px solid #1e293b', borderRadius: 12, padding: 20 },
    kpiLabel: { fontSize: 12, color: '#94a3b8', textTransform: 'uppercase', letterSpacing: 1, margin: '0 0 8px' },
    kpiValue: { fontSize: 28, fontWeight: 700, margin: '0 0 4px' },
    muted: { fontSize: 12, color: '#64748b', margin: 0 },
    barBg: { height: 6, background: '#1e293b', borderRadius: 3, marginTop: 12, overflow: 'hidden' },
    barFill: { height: '100%', borderRadius: 3, transition: 'width 0.4s ease' },
    sliderRow: { display: 'flex', alignItems: 'center', gap: 16, margin: '20px 0 8px' },
    sliderLabel: { fontSize: 12, color: '#64748b', whiteSpace: 'nowrap' },
    slider: { flex: 1, accentColor: '#6366f1' },
    refreshBtn: {
        background: '#1e293b', color: '#94a3b8', border: '1px solid #334155',
        borderRadius: 8, padding: '8px 16px', cursor: 'pointer', fontSize: 13
    },
    center: { display: 'flex', flexDirection: 'column', alignItems: 'center', justifyContent: 'center', height: '60vh' },
    spinner: {
        width: 32, height: 32, border: '3px solid #1e293b', borderTop: '3px solid #6366f1',
        borderRadius: '50%', animation: 'spin 1s linear infinite'
    },
    code: { background: '#1e293b', padding: '1px 6px', borderRadius: 4, fontSize: 12, fontFamily: 'monospace' },
}
