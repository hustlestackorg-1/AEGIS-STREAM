/** @type {import('tailwindcss').Config} */
module.exports = {
    content: [
        './src/pages/**/*.{js,ts,jsx,tsx,mdx}',
        './src/components/**/*.{js,ts,jsx,tsx,mdx}',
        './src/app/**/*.{js,ts,jsx,tsx,mdx}',
    ],
    theme: {
        extend: {
            colors: {
                aegis: {
                    bg: '#0a0f1e',
                    surface: '#111827',
                    card: '#1a2235',
                    border: '#1e2d45',
                    accent: '#3b82f6',
                    danger: '#ef4444',
                    warn: '#f59e0b',
                    success: '#10b981',
                    severe: '#7c3aed',
                    muted: '#6b7280',
                },
            },
            fontFamily: {
                sans: ['Inter', 'system-ui', 'sans-serif'],
                mono: ['JetBrains Mono', 'monospace'],
            },
        },
    },
    plugins: [],
}
