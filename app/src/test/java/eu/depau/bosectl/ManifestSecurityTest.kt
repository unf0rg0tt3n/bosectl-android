package eu.depau.bosectl

import java.io.File
import javax.xml.parsers.DocumentBuilderFactory
import org.junit.Assert.assertEquals
import org.junit.Test
import org.w3c.dom.Element

private const val ANDROID_NS = "http://schemas.android.com/apk/res/android"

class ManifestSecurityTest {

    private fun manifest(path: String): Element =
        DocumentBuilderFactory.newInstance().apply { isNamespaceAware = true }
            .newDocumentBuilder().parse(File(path)).documentElement

    @Test
    fun probeReceiverRequiresShellOnlyPermission() {
        val receiver = manifest("src/probe/AndroidManifest.xml")
            .getElementsByTagName("receiver").item(0) as Element
        // DUMP is held by adb shell but cannot be granted to ordinary apps.
        assertEquals(
            "android.permission.DUMP",
            receiver.getAttributeNS(ANDROID_NS, "permission"),
        )
    }

    @Test
    fun backupIsDisabled() {
        val application = manifest("src/main/AndroidManifest.xml")
            .getElementsByTagName("application").item(0) as Element
        assertEquals("false", application.getAttributeNS(ANDROID_NS, "allowBackup"))
        assertEquals(
            "@xml/data_extraction_rules",
            application.getAttributeNS(ANDROID_NS, "dataExtractionRules"),
        )
    }

    @Test
    fun dataExtractionRulesExcludeCloudBackupAndDeviceTransfer() {
        val rules = manifest("src/main/res/xml/data_extraction_rules.xml")
        for (sectionName in listOf("cloud-backup", "device-transfer")) {
            val sections = rules.getElementsByTagName(sectionName)
            assertEquals("Expected <$sectionName> section", 1, sections.length)
            val section = sections.item(0) as Element
            val excludes = section.getElementsByTagName("exclude")
            val domains = (0 until excludes.length)
                .map { (excludes.item(it) as Element).getAttribute("domain") }
                .toSet()
            assertEquals(
                setOf("root", "file", "database", "sharedpref", "external"),
                domains,
            )
        }
    }
}
