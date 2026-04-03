import { NextResponse } from 'next/server'
import type { NextRequest } from 'next/server'

/**
 * RBAC Middleware for the Investigator Dashboard
 *
 * Roles:
 *   investigator — Full access (view + override + mark fraud)
 *   analyst      — Read-only (no POST/PUT/DELETE to alert actions)
 *   admin        — All access including /risk-controls page
 *
 * JWT claim: { sub, role, exp }
 * Token source: Authorization: Bearer <JWT> or session cookie `aegis_token`
 */

const PUBLIC_PATHS = ['/', '/login', '/api/health', '/_next']

const ROLE_PERMISSIONS: Record<string, string[]> = {
    admin: ['.*'],                        // All paths
    investigator: ['/alerts', '/dashboard'],     // Full alert management
    analyst: ['/alerts', '/dashboard'],     // Read-only
}

const READ_ONLY_METHODS = ['GET', 'HEAD']

function decodeJWT(token: string): { sub: string; role: string; exp: number } | null {
    try {
        const payload = token.split('.')[1]
        if (!payload) return null
        const decoded = JSON.parse(Buffer.from(payload, 'base64url').toString('utf-8'))
        if (decoded.exp && decoded.exp < Date.now() / 1000) return null
        return decoded
    } catch {
        return null
    }
}

export function middleware(request: NextRequest): NextResponse {
    const { pathname } = request.nextUrl

    // Allow public paths
    if (PUBLIC_PATHS.some(p => pathname.startsWith(p))) {
        return NextResponse.next()
    }

    // Extract JWT from cookie or Authorization header
    const token =
        request.cookies.get('aegis_token')?.value ||
        request.headers.get('authorization')?.replace('Bearer ', '')

    if (!token) {
        return NextResponse.redirect(new URL('/login', request.url))
    }

    const claims = decodeJWT(token)
    if (!claims) {
        const res = NextResponse.redirect(new URL('/login', request.url))
        res.cookies.delete('aegis_token')
        return res
    }

    const { role } = claims

    // Risk controls page — admin only
    if (pathname.startsWith('/risk-controls') && role !== 'admin') {
        return NextResponse.json({ error: 'Forbidden: admin role required' }, { status: 403 })
    }

    // Analysts can only read
    if (role === 'analyst' && !READ_ONLY_METHODS.includes(request.method)) {
        return NextResponse.json(
            { error: 'Forbidden: analyst role is read-only' },
            { status: 403 }
        )
    }

    // Valid session — attach role as a header for server components
    const res = NextResponse.next()
    res.headers.set('X-User-Role', role)
    res.headers.set('X-User-Sub', claims.sub)
    return res
}

export const config = {
    matcher: ['/((?!_next/static|_next/image|favicon.ico).*)'],
}
