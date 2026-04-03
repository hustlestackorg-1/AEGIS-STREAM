/** @type {import('next').NextConfig} */
const nextConfig = {
    output: 'standalone',
    experimental: { serverActions: { allowedOrigins: ['*'] } },
}
module.exports = nextConfig
