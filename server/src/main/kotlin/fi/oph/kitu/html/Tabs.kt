package fi.oph.kitu.html

import kotlinx.html.FlowContent
import kotlinx.html.a
import kotlinx.html.li
import kotlinx.html.nav
import kotlinx.html.ul

data class Tab(
    val label: String,
    val href: String,
    val selected: Boolean,
)

fun FlowContent.tabs(
    tabs: List<Tab>,
    testId: String = "tabs",
) {
    nav(classes = "tabs") {
        attributes["data-testid"] = testId
        ul {
            tabs.forEach { tab ->
                li {
                    a(href = tab.href) {
                        if (tab.selected) attributes["aria-current"] = "page"
                        +tab.label
                    }
                }
            }
        }
    }
}
