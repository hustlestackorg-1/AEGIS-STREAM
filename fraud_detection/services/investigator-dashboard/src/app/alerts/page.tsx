import { getAlerts } from '@/lib/api'
import RiskBadge from '@/components/RiskBadge'
import Link from 'next/link'
import { format } from 'date-fns'

export const revalidate = 10

export default async function AlertsPage({
    searchParams,
}: {
    searchParams: { page?: string; risk_tier?: string; user_id?: string }
}) {
    const page = Number(searchParams.page ?? 1)
    const risk_tier = searchParams.risk_tier
    const user_id = searchParams.user_id

    const { items: alerts, total } = await getAlerts({ page, page_size: 25, risk_tier, user_id }).catch(() => ({ items: [], total: 0 }))
    const totalPages = Math.ceil(total / 25)

    const tiers = ['', 'low', 'medium', 'high', 'severe', 'critical']

    return (
        <div className="space-y-6">
            <div className="flex items-center justify-between">
                <div>
                    <h1 className="text-2xl font-bold text-white">Fraud Alerts</h1>
                    <p className="text-aegis-muted text-sm mt-1">{total.toLocaleString()} alerts total</p>
                </div>
                {/* Tier filter */}
                <div className="flex gap-2">
                    {tiers.map(t => (
                        <Link
                            key={t || 'all'}
                            href={`/alerts?${t ? `risk_tier=${t}` : ''}`}
                            className={`text-xs px-3 py-1.5 rounded-full border transition-colors ${(risk_tier ?? '') === t
                                    ? 'bg-aegis-accent border-aegis-accent text-white'
                                    : 'border-aegis-border text-aegis-muted hover:text-white hover:border-gray-500'
                                }`}
                        >
                            {t ? t.toUpperCase() : 'ALL'}
                        </Link>
                    ))}
                </div>
            </div>

            <div className="card overflow-x-auto">
                {alerts.length === 0 ? (
                    <p className="text-aegis-muted text-sm text-center py-16">No alerts matching your filter.</p>
                ) : (
                    <table className="w-full text-sm">
                        <thead>
                            <tr className="text-aegis-muted text-xs uppercase tracking-wider border-b border-aegis-border">
                                <th className="text-left pb-3 pr-5">Alert ID</th>
                                <th className="text-left pb-3 pr-5">User</th>
                                <th className="text-right pb-3 pr-5">Amount</th>
                                <th className="text-left pb-3 pr-5">Tier</th>
                                <th className="text-left pb-3 pr-5">Score</th>
                                <th className="text-left pb-3 pr-5">Reason</th>
                                <th className="text-left pb-3">Time</th>
                            </tr>
                        </thead>
                        <tbody className="divide-y divide-aegis-border/50">
                            {alerts.map(a => (
                                <tr key={a.alert_id} className="hover:bg-white/5 transition-colors group">
                                    <td className="py-3 pr-5">
                                        <Link href={`/alerts/${a.alert_id}`} className="font-mono text-xs text-aegis-accent group-hover:underline">
                                            {a.alert_id.slice(0, 8)}…
                                        </Link>
                                    </td>
                                    <td className="py-3 pr-5 font-mono text-xs text-gray-400">{a.user_id.slice(0, 14)}</td>
                                    <td className="py-3 pr-5 text-right font-mono font-medium text-white">{a.currency} {a.amount.toFixed(2)}</td>
                                    <td className="py-3 pr-5"><RiskBadge tier={a.risk_tier} /></td>
                                    <td className="py-3 pr-5 font-mono text-xs text-amber-400">{a.anomaly_score.toFixed(5)}</td>
                                    <td className="py-3 pr-5 text-aegis-muted text-xs max-w-xs truncate">{a.reason}</td>
                                    <td className="py-3 text-aegis-muted text-xs">{format(new Date(a.alerted_at), 'MMM dd HH:mm:ss')}</td>
                                </tr>
                            ))}
                        </tbody>
                    </table>
                )}
            </div>

            {/* Pagination */}
            {totalPages > 1 && (
                <div className="flex justify-center gap-2">
                    {Array.from({ length: Math.min(totalPages, 7) }, (_, i) => i + 1).map(p => (
                        <Link
                            key={p}
                            href={`/alerts?page=${p}${risk_tier ? `&risk_tier=${risk_tier}` : ''}`}
                            className={`w-8 h-8 flex items-center justify-center text-xs rounded-lg border transition-colors ${p === page ? 'bg-aegis-accent border-aegis-accent text-white' : 'border-aegis-border text-aegis-muted hover:text-white'
                                }`}
                        >
                            {p}
                        </Link>
                    ))}
                </div>
            )}
        </div>
    )
}
