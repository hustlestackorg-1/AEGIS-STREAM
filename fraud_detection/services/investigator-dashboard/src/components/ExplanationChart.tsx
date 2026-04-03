'use client'
import { FeatureContribution } from '@/lib/api'
import { BarChart, Bar, XAxis, YAxis, Tooltip, ResponsiveContainer, Cell } from 'recharts'

interface Props {
    contributions: FeatureContribution[]
}

export default function ExplanationChart({ contributions }: Props) {
    const data = contributions.slice(0, 8).map(c => ({
        name: c.feature_name.replace(/_/g, ' '),
        value: Number(c.shap_value.toFixed(4)),
        direction: c.direction,
        raw: c.feature_value,
    }))

    return (
        <div className="card">
            <h3 className="text-sm font-semibold text-gray-200 mb-1">SHAP Feature Contributions</h3>
            <p className="text-xs text-aegis-muted mb-4">
                Why this transaction was flagged — ranked by impact magnitude
            </p>
            <ResponsiveContainer width="100%" height={240}>
                <BarChart data={data} layout="vertical" margin={{ left: 8, right: 24 }}>
                    <XAxis type="number" tick={{ fontSize: 11, fill: '#6b7280' }} axisLine={false} tickLine={false} />
                    <YAxis
                        type="category"
                        dataKey="name"
                        width={148}
                        tick={{ fontSize: 11, fill: '#9ca3af' }}
                        axisLine={false}
                        tickLine={false}
                    />
                    <Tooltip
                        contentStyle={{ backgroundColor: '#1a2235', border: '1px solid #1e2d45', borderRadius: 8, fontSize: 12 }}
                        formatter={(val: number, _name: string, props: any) => [
                            `SHAP: ${val.toFixed(4)}  |  Raw: ${props.payload.raw}`,
                            props.payload.name,
                        ]}
                    />
                    <Bar dataKey="value" radius={[0, 4, 4, 0]}>
                        {data.map((d, i) => (
                            <Cell
                                key={i}
                                fill={d.direction === 'increases_risk' ? '#ef4444' : '#10b981'}
                                fillOpacity={0.8}
                            />
                        ))}
                    </Bar>
                </BarChart>
            </ResponsiveContainer>
            <div className="flex gap-4 mt-3">
                <span className="flex items-center gap-1.5 text-xs text-aegis-muted">
                    <span className="w-3 h-3 rounded-sm bg-red-500/80 inline-block" /> Increases risk
                </span>
                <span className="flex items-center gap-1.5 text-xs text-aegis-muted">
                    <span className="w-3 h-3 rounded-sm bg-emerald-500/80 inline-block" /> Decreases risk
                </span>
            </div>
        </div>
    )
}
