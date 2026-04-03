/**
 * Server-side Alert API client — API key is never exposed to the browser.
 */

const API_BASE = process.env.ALERT_API_URL ?? 'http://alert-api:8001'
const API_KEY = process.env.ALERT_API_KEY ?? ''

export interface FeatureContribution {
    feature_name: string
    shap_value: number
    direction: 'increases_risk' | 'decreases_risk'
    feature_value: number
}

export interface FraudAlert {
    alert_id: string
    transaction_id: string
    user_id: string
    amount: number
    currency: string
    risk_tier: 'low' | 'medium' | 'high' | 'severe' | 'critical'
    anomaly_score: number
    alerted_at: string
    reason: string
    explanation?: FeatureContribution[]
}

export interface AlertsResponse {
    items: FraudAlert[]
    total: number
    page: number
    page_size: number
}

async function apiFetch<T>(path: string): Promise<T> {
    const res = await fetch(`${API_BASE}${path}`, {
        headers: { 'X-API-Key': API_KEY },
        next: { revalidate: 10 }, // ISR — revalidate every 10s
    })
    if (!res.ok) throw new Error(`API error ${res.status}: ${path}`)
    return res.json()
}

export async function getAlerts(params?: {
    page?: number
    page_size?: number
    risk_tier?: string
    user_id?: string
}): Promise<AlertsResponse> {
    const qs = new URLSearchParams()
    if (params?.page) qs.set('page', String(params.page))
    if (params?.page_size) qs.set('page_size', String(params.page_size))
    if (params?.risk_tier) qs.set('risk_tier', params.risk_tier)
    if (params?.user_id) qs.set('user_id', params.user_id)
    return apiFetch<AlertsResponse>(`/api/alerts?${qs}`)
}

export async function getAlert(alertId: string): Promise<FraudAlert> {
    return apiFetch<FraudAlert>(`/api/alerts/${alertId}`)
}
