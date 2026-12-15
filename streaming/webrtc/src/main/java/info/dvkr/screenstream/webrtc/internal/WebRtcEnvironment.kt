package info.dvkr.screenstream.webrtc.internal

import android.content.Context
import org.koin.core.annotation.Singleton
import java.net.Inet4Address
import java.net.NetworkInterface

@Singleton
internal class WebRtcEnvironment(context: Context) {
    internal val appContext: Context = context.applicationContext
    internal val packageName: String = appContext.packageName
    internal val defaultPort: Int = 8081

    internal fun getLanServerUrl(port: Int = defaultPort): String {
        val ip = findBestLanIpv4Address() ?: "127.0.0.1"
        return "http://$ip:$port"
    }

    internal fun findBestLanIpv4Address(): String? {
        val candidates = mutableListOf<Pair<Int, String>>()
        val interfaces = runCatching { NetworkInterface.getNetworkInterfaces()?.toList().orEmpty() }.getOrDefault(emptyList())
        for (iface in interfaces) {
            val isUp = runCatching { iface.isUp && !iface.isLoopback }.getOrDefault(false)
            if (!isUp) continue
            val name = iface.name.lowercase()
            val priority = when {
                name.startsWith("wlan") || name.startsWith("wl") -> 100
                name.startsWith("ap") || name.startsWith("swlan") || name.startsWith("softap") -> 95
                name.startsWith("eth") || name.startsWith("en") -> 90
                name.startsWith("rndis") || name.startsWith("usb") -> 85
                name.startsWith("tun") || name.startsWith("tap") || name.startsWith("wg") -> 30
                name.startsWith("rmnet") || name.startsWith("ccmni") || name.startsWith("pdp") -> 20
                else -> 50
            }
            for (addr in iface.inetAddresses.toList()) {
                if (addr !is Inet4Address || addr.isLoopbackAddress || addr.isLinkLocalAddress) continue
                val host = addr.hostAddress ?: continue
                val score = priority + if (addr.isSiteLocalAddress) 10 else 0
                candidates.add(score to host)
            }
        }
        return candidates.maxByOrNull { it.first }?.second
    }
}
