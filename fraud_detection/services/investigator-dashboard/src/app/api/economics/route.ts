import { NextResponse } from 'next/server'

const API_URL = process.env.ALERT_API_URL ?? 'http://alert-api:8001'
const API_KEY = process.env.ALERT_API_KEY ?? ''

export const revalidate = 30  // ISR: recompute every 30s

export async function GET() {
    try {
        // Fetch recent alert stats from Alert API
        const [alertsRes, scoreRes] = await Promise.all([
            fetch(`${API_URL}/alerts?limit=500&hours=24`, {
                headers: { 'X-API-Key': API_KEY },
                next: { revalidate: 30 },
            }),
            fetch(`${API_URL}/stats/scores?hours=24`, {
                headers: { 'X-API-Key': API_KEY },
                next: { revalidate: 30 },
            }).catch(() => null),
        ])

        const alerts: any[] = alertsRes.ok ? (await alertsRes.json()).alerts ?? [] : []
        const scoreStats = scoreRes?.ok ? await scoreRes.json() : null

        const total = alerts.length
        const fraud = alerts.filter((a: any) => a.is_fraud).length
        const manualReview = alerts.filter((a: any) =>
            ['high', 'severe', 'critical'].includes(a.risk_tier)
        ).length

        // Approval rate = non-fraud / total (approximated from our scored window)
        const nonFraud = total - fraud
        const approvalRate = total > 0 ? nonFraud / total : 0.98
        const fpr = total > 0 ? (manualReview - fraud) / Math.max(nonFraud, 1) : 0.02
        const manualReviewRate = total > 0 ? manualReview / total : 0.05

        // Fraud loss prevented — sum of fraud alert amounts
        const fraudLossPrevented = alerts
            .filter((a: any) => a.is_fraud)
            .reduce((sum: number, a: any) => sum + (a.amount ?? 0), 0)

        // Review cost model: $8 per manual review on average
        const REVIEW_COST_PER_CASE = 8
        const reviewCost = manualReview * REVIEW_COST_PER_CASE

        return NextResponse.json({
            window_hours: 24,
            total_scored: total,
            fraud_detected: fraud,
            manual_review_queue: manualReview,
            metrics: {
                approval_rate: parseFloat(approvalRate.toFixed(4)),
                false_positive_rate: parseFloat(fpr.toFixed(4)),
                manual_review_rate: parseFloat(manualReviewRate.toFixed(4)),
            },
            economics: {
                fraud_loss_prevented_usd: parseFloat(fraudLossPrevented.toFixed(2)),
                review_cost_usd: parseFloat(reviewCost.toFixed(2)),
                net_value_usd: parseFloat((fraudLossPrevented - reviewCost).toFixed(2)),
                cost_per_fraud_caught: fraud > 0 ? parseFloat((reviewCost / fraud).toFixed(2)) : 0,
            },
            score_distribution: scoreStats ?? null,
        })
    } catch (err) {
        return NextResponse.json({ error: 'Failed to load economics data' }, { status: 503 })
    }
}
