import HpcComposeBarCore
import SwiftUI

struct BarSettingsView: View {
    enum Tab: String, CaseIterable {
        case general, projects, notifications, about
    }

    let vm: BarViewModel
    @ViewState var tab: Tab = .general
    @AppStorage(BarDefaults.petEnabled) private var petEnabled = true
    @AppStorage(BarDefaults.fleetSummary) private var fleetSummary = true
    @AppStorage(BarDefaults.menuBarIcon) private var menuBarIcon = MenuBarIconStyle.chip.rawValue
    @AppStorage(BarDefaults.soundForUrgentOnly) private var soundForUrgentOnly = true

    var body: some View {
        TabView(selection: $tab) {
            general.tabItem { Label("General", systemImage: "gearshape") }.tag(Tab.general)
            projects.tabItem { Label("Projects", systemImage: "folder") }.tag(Tab.projects)
            notifications.tabItem { Label("Notifications", systemImage: "bell") }.tag(Tab.notifications)
            about.tabItem { Label("About", systemImage: "info.circle") }.tag(Tab.about)
        }
        .frame(width: 480, height: 430)
        .task {
            vm.refreshLaunchAtLogin()
            await vm.loadToolInfo()
        }
    }

    private var general: some View {
        Form {
            Section {
                Toggle("Launch at login", isOn: Binding(
                    get: { vm.launchAtLogin.isEnabled },
                    set: { vm.setLaunchAtLogin($0) }
                ))
                .disabled(!vm.launchAtLogin.canChange)
            } footer: {
                if let note = vm.launchAtLogin.note { footnote(note) }
            }
            Section {
                Picker("Menu bar icon", selection: $menuBarIcon) {
                    ForEach(MenuBarIconStyle.allCases) { style in
                        Text(style.title).tag(style.rawValue)
                    }
                }
                Toggle("Show Batch in popover", isOn: $petEnabled)
                Toggle("GPU and power totals", isOn: $fleetSummary)
            }
            Section {
                LabeledContent("Polling") {
                    Text(vm.toolInfo.config?.pollingSummary ?? configUnavailable)
                }
                Button("Open config.toml") { vm.openConfigFile() }
                    .help("Change poll_interval_seconds and keepalive_policy")
            } footer: {
                if let error = vm.settingsError { footnote(error) }
            }
        }
        .formStyle(.grouped)
    }

    private var projects: some View {
        let tracked = vm.monitoredIsExample ? [] : vm.monitoredSnapshot?.projects ?? []
        return Form {
            Section {
                if tracked.isEmpty { Text("No projects tracked yet").foregroundStyle(.secondary) }
                ForEach(Array(tracked.enumerated()), id: \.offset) { _, project in
                    let remote = !(project.remote ?? "").isEmpty
                    HStack(alignment: .firstTextBaseline, spacing: 8) {
                        VStack(alignment: .leading, spacing: 2) {
                            Text(project.alias)
                            Text(project.projectRoot)
                                .font(.system(size: DesignTypography.callout, design: .monospaced))
                                .foregroundStyle(.secondary)
                                .lineLimit(1)
                                .truncationMode(.middle)
                                .help(project.projectRoot)
                                .textSelection(.enabled)
                        }
                        Spacer(minLength: 8)
                        VStack(alignment: .trailing, spacing: 2) {
                            Label(remote ? project.placement : "Local", systemImage: remote ? "network" : "laptopcomputer")
                                .font(.system(size: DesignTypography.callout))
                                .help(project.remote ?? "Runs on this machine")
                            Text(project.state.words)
                                .font(.system(size: DesignTypography.callout))
                                .foregroundStyle(.secondary)
                                .help(project.note ?? "")
                        }
                    }
                }
            }
            Section {
                Button("Open projects.toml") { vm.openProjectsFile() }
                    .help(BarViewModel.projectsFile.path)
            } footer: {
                if let error = vm.settingsError { footnote(error) }
            }
        }
        .formStyle(.grouped)
    }

    private var notifications: some View {
        let clock = Calendar.current.dateComponents([.hour, .minute], from: Date())
        let minute = (clock.hour ?? 0) * 60 + (clock.minute ?? 0)
        return Form {
            if vm.notificationsDenied {
                Section {
                    LabeledContent("Notifications are off for this app") {
                        Button("Open System Settings") { vm.openNotificationSettings() }
                    }
                }
            }
            Section {
                Toggle("Sound for urgent alerts only", isOn: $soundForUrgentOnly)
            } footer: {
                footnote("Urgent: a job failed, or a running job needs you.")
            }
            Section {
                LabeledContent("Quiet hours") {
                    Text(vm.toolInfo.config?.quietHoursSummary(minuteOfDay: minute) ?? configUnavailable)
                }
                Button("Open config.toml") { vm.openConfigFile() }
                    .help("Change [quiet_hours]")
            } footer: {
                footnote(vm.settingsError ?? "Urgent alerts do not wait for quiet hours to end.")
            }
        }
        .formStyle(.grouped)
    }

    private var about: some View {
        Form {
            tool("hpc-compose-bar", version: vm.toolInfo.barVersion, path: vm.toolInfo.barPath)
            tool("hpc-compose", version: vm.toolInfo.hpcComposeVersion, path: vm.toolInfo.hpcComposePath)
        }
        .formStyle(.grouped)
    }

    private func tool(_ name: String, version: String?, path: String?) -> some View {
        Section(name) {
            LabeledContent("Version", value: version ?? "unknown")
            LabeledContent("Path") {
                Text(path ?? "not found")
                    .font(.system(size: DesignTypography.callout, design: .monospaced))
                    .lineLimit(2)
                    .truncationMode(.middle)
                    .textSelection(.enabled)
            }
        }
    }

    private var configUnavailable: String {
        vm.toolInfo.configError.map { "config.toml could not be read: \($0)" } ?? "Reading config.toml…"
    }

    private func footnote(_ text: String) -> some View {
        Text(text)
            .font(.system(size: DesignTypography.callout))
            .foregroundStyle(.secondary)
            .fixedSize(horizontal: false, vertical: true)
    }
}
