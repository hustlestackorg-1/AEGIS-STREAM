import { getAlerts } from '@/lib/api'
import RiskBadge from '@/components/RiskBadge'
import Link from 'next/link'
import { format } from 'date-fns'

export const revalidate = 10

export default async function Dashboard() {
    const { items: alerts, total } = await getAlerts({ page: 1, page_size: 5, risk_tier: 'high' }).catch(() => ({ items: [], total: 0 }))
    const { items: severe } = await getAlerts({ page: 1, page_size: 5, risk_tier: 'severe' }).catch(() => ({ items: [] }))
    const allRecent = await getAlerts({ page: 1, page_size: 20 }).catch(() => ({ items: [], total: 0 }))

    const stats = [
        { label: 'Total Alerts', value: allRecent.total, color: 'text-white' },
        { label: 'High Risk', value: total, color: 'text-red-400' },
        { label: 'Severe', value: severe.items.length, color: 'text-purple-400' },
        { label: 'Avg Score', value: allRecent.items.length ? (allRecent.items.reduce((a, b) => a + Math.abs(b.anomaly_score), 0) / allRecent.items.length).toFixed(3) : '—', color: 'text-amber-400' },
    ]

    return (
        <div className="space-y-8">
            <div>
                <h1 className="text-2xl font-bold text-white">Fraud Operations Center</h1>
                <p className="text-aegis-muted mt-1 text-sm">Real-time fraud alert monitoring and investigation</p>
            </div>

            {/* Stats row */}
            <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
                {stats.map(s => (
                    <div key={s.label} className="card glow-blue">
                        <p className="text-aegis-muted text-xs uppercase tracking-widest">{s.label}</p>
                        <p className={`text-3xl font-bold mt-1 font-mono ${s.color}`}>{s.value}</p>
                    </div>
                ))}
            </div>

            {/* Recent high-risk alerts */}
            <div className="card">
                <div className="flex items-center justify-between mb-4">
                    <h2 className="font-semibold text-white">Recent High-Risk Alerts</h2>
                    <Link href="/alerts" className="text-xs text-aegis-accent hover:underline">View all →</Link>
                </div>
                {allRecent.items.length === 0 ? (
                    <p className="text-aegis-muted text-sm text-center py-8">No alerts yet. Run the load simulator to generate data.</p>
                ) : (
                    <div className="overflow-x-auto">
                        <table className="w-full text-sm">
                            <thead>
                                <tr className="text-aegis-muted text-xs uppercase tracking-wider border-b border-aegis-border">
                                    <th className="text-left pb-3 pr-4">Transaction</th>
                                    <th className="text-left pb-3 pr-4">User</th>
                                    <th className="text-right pb-3 pr-4">Amount</th>
                                    <th className="text-left pb-3 pr-4">Tier</th>
                                    <th className="text-left pb-3 pr-4">Score</th>
                                    <th className="text-left pb-3">Alerted</th>
                                </tr>
                            </thead>
                            <tbody className="divide-y divide-aegis-border/60">
                                {allRecent.items.map(alert => (
                                    <tr key={alert.alert_id} className="hover:bg-white/5 transition-colors">
                                        <td className="py-3 pr-4">
                                            <Link href={`/alerts/${alert.alert_id}`} className="font-mono text-xs text-aegis-accent hover:underline">
                                                {alert.transaction_id.slice(0, 8)}…
                                            </Link>
                                        </td>
                                        <td className="py-3 pr-4 text-gray-300 font-mono text-xs">{alert.user_id.slice(0, 12)}</td>
                                        <td className="py-3 pr-4 text-right font-mono font-medium">{alert.currency} {alert.amount.toFixed(2)}</td>
                                        <td className="py-3 pr-4"><RiskBadge tier={alert.risk_tier} /></td>
                                        <td className="py-3 pr-4 font-mono text-xs text-amber-400">{alert.anomaly_score.toFixed(4)}</td>
                                        <td className="py-3 text-aegis-muted text-xs">{format(new Date(alert.alerted_at), 'HH:mm:ss')}</td>
                                    </tr>
                                ))}
                            </tbody>
                        </table>
                    </div>
                )}
            </div>
        </div>
    )
}
