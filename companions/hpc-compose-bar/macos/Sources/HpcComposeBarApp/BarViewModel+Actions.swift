import AppKit
import HpcComposeBarCore
import ServiceManagement
import SwiftUI

extension BarViewModel {
    // MARK: Example data

    /// Shows example data from `hpc-compose-bar poll --demo`, run against a
    /// throwaway state folder so the user's snapshot.json, alert history,
    /// and polling stay untouched.
    func showExampleData() {
        guard mode == .interactive, !snapshots.isLoadingExample else { return }
        snapshots.isLoadingExample = true
        exampleLoadTaskSlot.replace(Task { @MainActor [weak self] in
            guard let self else { return }
            defer { self.snapshots.isLoadingExample = false }
            let folder = FileManager.default.temporaryDirectory
                .appendingPathComponent("hpc-compose-bar-example-\(ProcessInfo.processInfo.processIdentifier)")
            defer { try? FileManager.default.removeItem(at: folder) }
            let result = await BarCli.run(
                .pollDemo(stateDir: folder.path),
                timeoutSeconds: BarTimings.exampleLoadTimeoutSeconds
            )
            guard !Task.isCancelled else { return }
            if let diagnostic = result.diagnostic {
                self.polling.lastError = "Example data unavailable: \(diagnostic)"
                return
            }
            do {
                let example = try JSONDecoder().decode(BarSnapshot.self, from: Data(result.stdout.utf8))
                withAnimation(self.motionAllowed ? .easeInOut(duration: 0.2) : nil) {
                    self.snapshots.exampleSnapshot = example
                    self.selection.resetPresentation()
                }
            } catch {
                self.polling.lastError = "Example data unavailable: \(error.localizedDescription)"
            }
        })
    }

    /// Back to the user's own jobs. Example data in snapshot.json (`poll
    /// --demo`) is replaced by an ordinary poll.
    func exitExampleData() {
        if snapshots.exampleSnapshot == nil, monitoredIsExample {
            withAnimation(motionAllowed ? .easeInOut(duration: 0.2) : nil) {
                selection.resetPresentation()
            }
            refreshNow()
            return
        }
        guard snapshots.exampleSnapshot != nil else { return }
        withAnimation(motionAllowed ? .easeInOut(duration: 0.2) : nil) {
            snapshots.exampleSnapshot = nil
            selection.resetPresentation()
        }
        refreshToasts()
    }

    // MARK: Actions

    /// Opens a validated `hpc-compose` command in the user's terminal. Example
    /// data opens nothing.
    func open(
        _ action: HandOffAction,
        job: JobCardSnapshot? = nil,
        service: String? = nil,
        profile: String? = nil,
        remote: String? = nil
    ) {
        guard !isShowingExample else { return }
        runAction(.open(
            action: action,
            target: handoffTarget(job: job, service: service, profile: profile, remote: remote)
        ))
    }

    /// Starts the action that changes the job at its stage; each one asks first.
    func change(_ job: JobCardSnapshot) {
        switch actions(for: job).change {
        case .rerun: rerun(job)
        case .requestStop, .withdraw: requestStop(job)
        case nil: break
        }
    }

    /// Preview the actual files and cluster, then pin the approved command
    /// while the CLI rechecks the submission before opening Terminal.
    func rerun(_ job: JobCardSnapshot) {
        guard mode == .interactive,
              !isShowingExample,
              !polling.rerunningJobIds.contains(job.id),
              let file = job.rerunFile,
              actions(for: job).changeUnavailable == nil
        else { return }
        polling.rerunningJobIds.insert(job.id)
        let target = HandOffTargetArgs(job: job, composeFile: file)
        Task {
            defer { polling.rerunningJobIds.remove(job.id) }
            let result = await BarCli.run(
                .open(action: .rerun, target: target, dryRun: true),
                timeoutSeconds: BarTimings.actionTimeoutSeconds
            )
            guard !isShowingExample else { return }
            if let diagnostic = result.diagnostic {
                polling.lastError = "Cannot rerun job \(job.jobId). \(diagnostic)"
                return
            }
            let command = result.stdout.trimmingCharacters(in: .newlines)
            guard !command.isEmpty else {
                polling.lastError = "No rerun command was available for job \(job.jobId)."
                return
            }
            guard confirmationPresenter.confirmRerun(job: job, command: command) else { return }
            guard !isShowingExample else { return }
            runAction(.open(action: .rerun, target: target, expectCommand: command))
        }
    }

    /// After a confirmation naming the job, its cluster, and its folder,
    /// opens Terminal on `hpc-compose cancel --graceful` for a running job,
    /// or on `hpc-compose cancel` for a queued one. Never passes `--yes`, so
    /// Terminal asks again for a remote job; a local one is sent at once.
    func requestStop(_ job: JobCardSnapshot) {
        let actions = actions(for: job)
        guard mode == .interactive, let change = actions.change, change != .rerun,
              actions.changeUnavailable == nil
        else { return }
        guard confirmationPresenter.confirmStop(job: job, withdraw: change == .withdraw) else { return }
        open(change.handoffAction, job: job)
    }

    /// The dismissal to offer for `job` now; `nil` when there is none.
    func dismissal(for job: JobCardSnapshot) -> AlertDismissal? {
        isShowingExample ? nil : job.dismissal(nowUnix: currentNowUnix)
    }

    /// Marks `job` as seen or mutes it. The CLI rewrites snapshot.json, which
    /// updates the card, the counts, and the menu bar icon.
    func dismissAlert(of job: JobCardSnapshot) {
        guard let dismissal = dismissal(for: job) else { return }
        Task { await dismissAlert(of: job, dismissal) }
    }

    /// Runs `ack` or `snooze` first; only on success acknowledges matching
    /// transitions (for `.snooze`, non-urgent transitions only so failures and
    /// urgent alerts remain visible), removes matching Notification Center
    /// banners, and reloads `snapshot.json`.
    func dismissAlert(of job: JobCardSnapshot, _ dismissal: AlertDismissal) async {
        guard mode == .interactive else { return }
        let command = dismissal.command(for: job)
        let result = await BarCli.run(command, timeoutSeconds: BarTimings.actionTimeoutSeconds)
        if let diagnostic = result.diagnostic {
            polling.lastError = "\(command.label) failed: \(diagnostic)"
            return
        }
        polling.lastError = nil
        for transition in monitoredSnapshot?.transitions ?? [] where shouldAcknowledgeTransition(
            transition,
            forCardKey: job.id,
            dismissal: dismissal
        ) {
            rememberAcknowledged(transition.id)
        }
        refreshToasts()
        notifier?.removeDeliveredNotifications(forCardKey: job.id, matching: dismissal)
        reloadSnapshot()
    }

    /// Opens an interactive SSH sign-in for a cluster session, preserving
    /// `--remote <loginHost>` and omitting `--profile` for profile-less
    /// projects.
    func signIn(session: ClusterSessionSnapshot) {
        signIn(displayProfile: session.profile, loginHost: session.loginHost, session: session)
    }

    func signIn(profile: String, loginHost: String) {
        signIn(displayProfile: profile, loginHost: loginHost, session: nil)
    }

    private func signIn(displayProfile: String, loginHost: String, session: ClusterSessionSnapshot?) {
        guard !isShowingExample else { return }
        let target = monitoredSnapshot?.signInTarget(
            profile: displayProfile,
            loginHost: loginHost,
            session: session
        ) ?? SignInTarget(
            profile: session?.effectiveSettingsProfile
                ?? (displayProfile != loginHost && !displayProfile.isEmpty ? displayProfile : nil),
            projectRoot: session?.projectRoot.flatMap { $0.isEmpty ? nil : $0 }
        )
        let resolvedRemote: String? = loginHost.isEmpty ? nil : loginHost
        let projectRoot = target.projectRoot ?? knownProjectRoots["\(displayProfile)|\(loginHost)"]
        runAction(.open(
            action: .remoteLogin,
            target: HandOffTargetArgs(
                projectRoot: projectRoot,
                profile: target.profile,
                remote: resolvedRemote
            )
        ))
    }

    /// The folder a sign-in for a session runs in, so a settings profile
    /// defined by the project resolves: the session's own `project_root`,
    /// else a listed job's project folder, else the one last seen for the
    /// session. `nil` when none is known.
    func signInProjectRoot(profile displayProfile: String, loginHost: String) -> String? {
        if let root = monitoredSnapshot?.signInTarget(
            profile: displayProfile,
            loginHost: loginHost
        ).projectRoot, !root.isEmpty {
            return root
        }
        return knownProjectRoots["\(displayProfile)|\(loginHost)"]
    }

    /// Remembers each session's project folder from the jobs polled through it.
    func rememberProjectRoots(in snap: BarSnapshot) {
        guard !snap.demo else { return }
        var changed = false
        for session in snap.sessions {
            let root = snap.projectRoot(for: session)
            if let root, knownProjectRoots[session.id] != root {
                knownProjectRoots[session.id] = root
                changed = true
            }
        }
        if changed, mode == .interactive {
            defaults.set(knownProjectRoots, forKey: BarDefaults.knownProjectRoots)
        }
    }

    /// Copies the validated `hpc-compose` command for `action` to the clipboard.
    func copyCommand(_ action: HandOffAction, job: JobCardSnapshot, service: String? = nil) {
        guard !isShowingExample else { return }
        runAction(.copy(
            action: action,
            target: HandOffTargetArgs(job: job, service: service)
        ))
    }

    /// Copies the `Next` command of a failure so it reaches the same job as
    /// the card's buttons.
    func copyNextCommand(_ postMortem: PostMortemSnapshot, job: JobCardSnapshot) {
        guard !isShowingExample else { return }
        if let resolved = postMortem.resolvedNextCommand {
            copyText(resolved)
            return
        }
        guard let command = postMortem.fix else { return }
        if let actionName = launcherAction(forNextCommand: command, job: job),
           let action = HandOffAction(rawValue: actionName)
        {
            copyCommand(action, job: job)
        } else if let qualified = qualifiedNextCommand(command, for: job) {
            copyText(qualified)
        }
    }

    func copyText(_ text: String) {
        NSPasteboard.general.clearContents()
        NSPasteboard.general.setString(text, forType: .string)
    }

    private func handoffTarget(
        job: JobCardSnapshot?,
        service: String?,
        profile: String?,
        remote: String?
    ) -> HandOffTargetArgs {
        if let job {
            return HandOffTargetArgs(job: job, service: service)
        }
        return HandOffTargetArgs(profile: profile, remote: remote, service: service)
    }

    private func runAction(_ command: BarCliCommand) {
        guard mode == .interactive else { return }
        Task {
            let result = await BarCli.run(command, timeoutSeconds: BarTimings.actionTimeoutSeconds)
            if let diagnostic = result.diagnostic {
                polling.lastError = "\(command.label) failed: \(diagnostic)"
            }
        }
    }

    // MARK: Settings

    /// Mirrors `default_config_dir` in `src/config.rs`.
    static var projectsFile: URL {
        let env = ProcessInfo.processInfo.environment
        func set(_ name: String) -> URL? {
            env[name].flatMap { $0.trimmingCharacters(in: .whitespaces).isEmpty ? nil : URL(fileURLWithPath: $0) }
        }
        let folder = set("HPC_COMPOSE_BAR_CONFIG_DIR")
            ?? set("XDG_CONFIG_HOME")?.appendingPathComponent("hpc-compose-bar")
            ?? FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent(".config/hpc-compose-bar")
        return folder.appendingPathComponent("projects.toml")
    }

    /// Opens `projects.toml`, or a new one that says how to add a project.
    func openProjectsFile() {
        guard mode == .interactive else { return }
        openOrCreate(Self.projectsFile) {
            """
            # Projects the menu bar app watches. Add one from its folder with:
            #   hpc-compose-bar add
            #
            # [[projects]]
            # alias = "my-project"
            # project_root = "/path/to/project"

            """
        }
    }

    /// Opens `config.toml`, or a new one with every option commented out.
    func openConfigFile() {
        guard mode == .interactive else { return }
        let file = Self.projectsFile.deletingLastPathComponent().appendingPathComponent("config.toml")
        openOrCreate(file) {
            let result = await BarCli.run(
                .config(printDefaults: true),
                timeoutSeconds: BarTimings.actionTimeoutSeconds
            )
            if let diagnostic = result.diagnostic { throw ConfigFileError(message: diagnostic) }
            return result.stdout
        }
    }

    private struct ConfigFileError: LocalizedError {
        let message: String
        var errorDescription: String? { message }
    }

    private func openOrCreate(_ file: URL, contents: @escaping @MainActor () async throws -> String) {
        settings.settingsError = nil
        if FileManager.default.fileExists(atPath: file.path) { return openInEditor(file) }
        Task {
            do {
                let text = try await contents()
                try FileManager.default.createDirectory(
                    at: file.deletingLastPathComponent(),
                    withIntermediateDirectories: true
                )
                try Data(text.utf8).write(to: file, options: .withoutOverwriting)
                openInEditor(file)
            } catch {
                settings.settingsError = "Could not create \(file.lastPathComponent): \(error.localizedDescription)"
                polling.lastError = settings.settingsError
            }
        }
    }

    /// Opens `file` in the user's editor for it, else in TextEdit.
    private func openInEditor(_ file: URL) {
        if NSWorkspace.shared.urlForApplication(toOpen: file) != nil, NSWorkspace.shared.open(file) { return }
        NSWorkspace.shared.open(
            [file],
            withApplicationAt: URL(fileURLWithPath: "/System/Applications/TextEdit.app"),
            configuration: NSWorkspace.OpenConfiguration()
        )
    }

    func refreshLaunchAtLogin() {
        guard mode == .interactive else { return }
        settings.launchAtLogin = .current
    }

    func setLaunchAtLogin(_ enabled: Bool) {
        guard mode == .interactive, settings.launchAtLogin.canChange else { return }
        do {
            if enabled {
                try SMAppService.mainApp.register()
            } else {
                try SMAppService.mainApp.unregister()
            }
            settings.launchAtLogin = .current
        } catch {
            settings.launchAtLogin = .current
            settings.launchAtLogin.note = "macOS refused the change: \(error.localizedDescription)"
        }
    }

    /// Reads the effective config and the versions of both tools, locally.
    func loadToolInfo() async {
        guard mode == .interactive else { return }
        var info = ToolInfo()
        info.barPath = BarCli.executable()?.path
        async let config = BarCli.run(.config(json: true), timeoutSeconds: BarTimings.actionTimeoutSeconds)
        async let barVersion = BarCli.run(.version, timeoutSeconds: BarTimings.actionTimeoutSeconds)
        let printed = await config
        if printed.succeeded {
            do {
                info.config = try EffectiveConfig.decodeJSON(printed.stdout)
            } catch {
                info.configError = "Could not parse config JSON: \(error.localizedDescription)"
            }
        } else {
            info.configError = printed.diagnostic
        }
        info.barVersion = await barVersion.versionText
        if let tool = BarCli.resolve(info.config?.hpcComposeBin ?? "hpc-compose") {
            info.hpcComposePath = tool.path
            info.hpcComposeVersion = await BarCli.runProcess(
                tool,
                ["--version"],
                environment: BarCli.environment(),
                timeoutSeconds: BarTimings.actionTimeoutSeconds
            ).versionText
        }
        settings.toolInfo = info
    }

    /// Preview mode only: what the Settings window shows about the tools.
    func previewToolInfo(_ info: ToolInfo) {
        guard mode == .preview else { return }
        settings.toolInfo = info
    }
}
