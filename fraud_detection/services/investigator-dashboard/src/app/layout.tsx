import type { Metadata } from 'next'
import './globals.css'

export const metadata: Metadata = {
    title: 'AEGIS — Fraud Investigator Dashboard',
    description: 'Real-time fraud alert investigation and risk scoring platform',
}

export default function RootLayout({ children }: { children: React.ReactNode }) {
    return (
        <html lang="en">
            <body className="min-h-screen bg-aegis-bg text-gray-100">
                <nav className="border-b border-aegis-border bg-aegis-surface/80 backdrop-blur-sm sticky top-0 z-50">
                    <div className="max-w-7xl mx-auto px-6 flex items-center gap-4 h-14">
                        <div className="flex items-center gap-2">
                            <div className="w-7 h-7 rounded-full bg-blue-500 flex items-center justify-center text-xs font-bold">A</div>
                            <span className="font-semibold text-white tracking-wide">AEGIS</span>
                            <span className="text-aegis-muted text-sm ml-1">/ Investigator</span>
                        </div>
                        <div className="flex-1" />
                        <div className="flex gap-6 text-sm text-aegis-muted">
                            <a href="/" className="hover:text-white transition-colors">Dashboard</a>
                            <a href="/alerts" className="hover:text-white transition-colors">Alerts</a>
                        </div>
                        <div className="w-2 h-2 rounded-full bg-emerald-400 animate-pulse" title="Live" />
                    </div>
                </nav>
                <main className="max-w-7xl mx-auto px-6 py-8">
                    {children}
                </main>
            </body>
        </html>
    )
}
