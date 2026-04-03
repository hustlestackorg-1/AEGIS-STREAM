import clsx from 'clsx'

const TIER_STYLES: Record<string, string> = {
    low: 'badge-low',
    medium: 'badge-medium',
    high: 'badge-high',
    severe: 'badge-severe',
    critical: 'badge-critical',
}

const TIER_LABELS: Record<string, string> = {
    low: 'LOW', medium: 'MEDIUM', high: 'HIGH', severe: 'SEVERE', critical: 'CRITICAL',
}

export default function RiskBadge({ tier }: { tier: string }) {
    const t = tier.toLowerCase()
    return (
        <span className={clsx('text-xs font-mono font-semibold px-2 py-0.5 rounded-full', TIER_STYLES[t] ?? 'badge-medium')}>
            {TIER_LABELS[t] ?? tier.toUpperCase()}
        </span>
    )
}
