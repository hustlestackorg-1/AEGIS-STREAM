import { getAlert } from '@/lib/api'
import RiskBadge from '@/components/RiskBadge'
import ExplanationChart from '@/components/ExplanationChart'
import { notFound } from 'next/navigation'
import { format } from 'date-fns'
import Link from 'next/link'

export const revalidate = 30

export default async function AlertDetailPage({ params }: { params: { id: string } }) {
    const alert = await getAlert(params.id).catch(() => null)
    if (!alert) notFound()

    const fields: [string, string][] = [
        ['Alert ID', alert.alert_id],
        ['Transaction ID', alert.transaction_id],
        ['User ID', alert.user_id],
        ['Amount', `${alert.currency} ${alert.amount.toFixed(2)}`],
        ['Risk Tier', alert.risk_tier.toUpperCase()],
        ['Anomaly Score', alert.anomaly_score.toFixed(6)],
        ['Alerted At', format(new Date(alert.alerted_at), 'PPpp')],
    ]

    return (
        <div className="space-y-6">
            <div className="flex items-center gap-3">
                <Link href="/alerts" className="text-aegis-muted hover:text-white text-sm transition-colors">← Alerts</Link>
                <span className="text-aegis-border">/</span>
                <span className="text-sm font-mono text-gray-400">{alert.alert_id.slice(0, 8)}…</span>
                <RiskBadge tier={alert.risk_tier} />
            </div>

            <h1 className="text-2xl font-bold text-white">Alert Investigation</h1>

            <div className="grid md:grid-cols-2 gap-6">

                {/* Alert metadata */}
                <div className="card space-y-3">
                    <h2 className="font-semibold text-white text-sm uppercase tracking-wider mb-4">Transaction Details</h2>
                    {fields.map(([label, value]) => (
                        <div key={label} className="flex justify-between items-start gap-4">
                            <span className="text-aegis-muted text-xs uppercase tracking-wide shrink-0">{label}</span>
                            <span className={`text-right text-sm font-mono text-gray-200 break-all ${label === 'Anomaly Score' ? 'text-amber-400' : ''}`}>{value}</span>
                        </div>
                    ))}
                </div>

                {/* Alert reason + graph flags */}
                <div className="space-y-4">
                    <div className="card">
                        <h2 className="font-semibold text-white text-sm uppercase tracking-wider mb-3">Reason</h2>
                        <p className="text-gray-300 text-sm leading-relaxed">{alert.reason}</p>
                    </div>

                    <div className="card">
                        <h2 className="font-semibold text-white text-sm uppercase tracking-wider mb-3">Recommended Action</h2>
                        {alert.risk_tier === 'severe' || alert.risk_tier === 'critical' ? (
                            <div className="space-y-2">
                                <div className="flex items-center gap-2 text-sm text-red-300">
                                    <span className="w-2 h-2 rounded-full bg-red-400 animate-pulse" />
                                    Hard decline — block transaction at switch
                                </div>
                                <div className="flex items-center gap-2 text-sm text-red-300">
                                    <span className="w-2 h-2 rounded-full bg-red-400" />
                                    Freeze associated card and notify AML team
                                </div>
                            </div>
                        ) : alert.risk_tier === 'high' ? (
                            <p className="text-sm text-amber-300">Route to manual review — delay settlement pending investigation</p>
                        ) : (
                            <p className="text-sm text-emerald-300">Trigger Step-Up Authentication (3DS / OTP)</p>
                        )}
                    </div>
                </div>
            </div>

            {/* SHAP Explanation Chart */}
            {alert.explanation && alert.explanation.length > 0 ? (
                <ExplanationChart contributions={alert.explanation} />
            ) : (
                <div className="card text-center text-aegis-muted text-sm py-8">
                    No SHAP explanation available for this risk tier ({alert.risk_tier}). Explanations are generated for HIGH and SEVERE tiers only.
                </div>
            )}
        </div>
    )
}
