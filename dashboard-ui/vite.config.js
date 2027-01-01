import { defineConfig, loadEnv } from "vite";
import react from "@vitejs/plugin-react";
export default defineConfig(function (_a) {
    var mode = _a.mode;
    var env = loadEnv(mode, ".", "");
    return {
        base: env.VITE_BASE_PATH || "/",
        plugins: [react()],
        server: {
            proxy: {
                "/power_trends_v1.json": {
                    target: "https://energy.mixidility.com",
                    changeOrigin: true,
                    secure: true,
                },
                "/power_profile_v1.json": {
                    target: "https://d28yo76if4k3l1.cloudfront.net",
                    changeOrigin: true,
                    secure: true,
                },
                "/dashboard_snapshot_v1.json": {
                    target: "https://d28yo76if4k3l1.cloudfront.net",
                    changeOrigin: true,
                    secure: true,
                },
            },
        },
    };
});
