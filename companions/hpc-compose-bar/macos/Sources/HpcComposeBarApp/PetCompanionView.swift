import AppKit
import HpcComposeBarCore
import SwiftUI

/// The in-popover companion: a 32x26pt button whose pet loops a two-frame
/// pose for its mood (1.2 s cycle) only while the popover is open, no job
/// needs action, and neither Reduce Motion nor Low Power Mode is on. Hovering perks it up with a spring
/// tilt; clicking makes it hop, and so does, once, a job that completed. It is decoration: the fleet summary has its
/// own setting, and the pet's line about the fleet is a tooltip, so nothing
/// the pet does covers the title or the freshness pill. The pet is drawn for
/// the fleet's freshness like the menu bar icon: an outline once data is
/// only last known, a slashed cheek offline, and the outline holding the
/// key while a cluster needs a sign-in, which is never presented as live.
struct PetCompanionButton: View {
    let vm: BarViewModel
    let pal: DesignPalette
    @ViewState private var hovering = false
    @ViewState private var celebrating = false
    @ViewState private var hopOffset: CGFloat = 0
    @ViewState private var hopTask: Task<Void, Never>?

    var body: some View {
        let hovered = hovering || vm.previewPetHover
        let state = vm.petState
        // Quiet during failures and for single-frame states (such as sleeping),
        // so nothing wakes up or moves unnecessarily.
        let animate = vm.isPopoverShown && vm.motionAllowed && !hovered && !celebrating
            && state != .alert && state.frames.count > 1
        let glance = vm.fleetGlance(of: vm.snapshot)
        let attention = vm.snapshot?.worstAttention ?? .none
        let freshness = vm.effectiveFreshness
        let tilt = hovered && (vm.motionAllowed || vm.mode == .preview)
        let description = "\(state.statusNote) · \(glance.bubble)"

        Button(action: hop) {
            TimelineView(.animation(minimumInterval: BarTimings.petFrameIntervalSeconds, paused: !animate)) { context in
                let frame = animate ? Int(context.date.timeIntervalSinceReferenceDate / BarTimings.petFrameIntervalSeconds) : 0
                let pose: PetPose = hovered
                    ? .hoverPerk
                    : (celebrating ? .celebrateHop : state.frames[frame % state.frames.count])
                Image(nsImage: MenuBarIconRenderer.render(
                    attention: attention,
                    freshness: freshness,
                    pet: true,
                    pose: pose
                ))
                .renderingMode(.template)
                .resizable()
                .interpolation(.high)
                .frame(width: 22, height: 22)
                .foregroundStyle(tint(state: state, attention: attention, freshness: freshness))
            }
            .frame(width: PopoverLayout.petButtonWidth, height: minimumClickTarget)
            .rotationEffect(.degrees(tilt ? -10 : 0))
            .scaleEffect(tilt ? 1.08 : 1)
            .offset(y: hopOffset)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .onHover { inside in
            withAnimation(vm.motionAllowed ? .spring(response: 0.25, dampingFraction: 0.6) : nil) {
                hovering = inside
            }
        }
        .onChange(of: vm.hopDue && vm.isPopoverShown, initial: true) { _, due in
            if due, vm.takeHop() { hop() }
        }
        .onChange(of: vm.motionAllowed) { _, allowed in
            if !allowed { cancelHop() }
        }
        .onDisappear { cancelHop() }
        .help(description)
        .accessibilityLabel("Batch the lynx")
        .accessibilityValue(description)
    }

    /// The CVD-safe semantic colour of `PetTintRole`.
    private func tint(state: PetState, attention: VisualAttention, freshness: Freshness) -> Color {
        switch PetTintRole(state: state, attention: attention, freshness: freshness) {
        case .signIn: return pal.authGlyph
        case .action: return pal.actionFill
        case .degraded: return pal.degradedFill
        case .healthy: return pal.healthyFill
        case .neutral: return pal.textSecondary
        }
    }

    private func cancelHop() {
        hopTask?.cancel()
        hopTask = nil
        hopOffset = 0
        celebrating = false
    }

    private func hop() {
        guard vm.motionAllowed else { return }
        hopTask?.cancel()
        celebrating = true
        withAnimation(.spring(response: 0.18, dampingFraction: 0.5)) { hopOffset = -4 }
        hopTask = Task { @MainActor in
            try? await Task.sleep(for: .milliseconds(BarTimings.petHopRiseMilliseconds))
            guard !Task.isCancelled else { return }
            if vm.motionAllowed {
                withAnimation(.spring(response: 0.3, dampingFraction: 0.55)) { hopOffset = 0 }
            } else {
                hopOffset = 0
            }
            try? await Task.sleep(for: .milliseconds(BarTimings.petHopSettleMilliseconds))
            guard !Task.isCancelled else { return }
            celebrating = false
            hopTask = nil
        }
    }
}
