import AppKit
import HpcComposeBarCore
import SwiftUI

/// The in-popover companion: a 32x26pt button whose pet loops a two-frame
/// pose for its mood (1.2 s cycle) only while the popover is open, no job
/// needs action, and neither Reduce Motion nor Low Power Mode is on. Hovering perks it up with a spring
/// tilt; clicking makes it hop. It is decoration: the fleet summary has its
/// own setting, and the pet's line about the fleet is a tooltip, so nothing
/// the pet does covers the title or the freshness pill. The pet is drawn for
/// the fleet's freshness like the menu bar icon: an outline once data is
/// only last known, a slashed cheek offline, and the outline holding the
/// key while a cluster needs a sign-in, which is never presented as live.
struct PetCompanionButton: View {
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette
    @ViewState private var hovering = false
    @ViewState private var celebrating = false
    @ViewState private var hopOffset: CGFloat = 0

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

        Button(action: tapped) {
            TimelineView(.animation(minimumInterval: 0.6, paused: !animate)) { context in
                let frame = animate ? Int(context.date.timeIntervalSinceReferenceDate / 0.6) : 0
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
            .frame(width: PopoverLayout.petButtonWidth, height: 26)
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
        .help(description)
        .accessibilityLabel("Batch the lynx")
        .accessibilityValue(description)
    }

    /// The sign-in blue while a cluster needs a sign-in; otherwise the
    /// CVD-safe semantic token matching the pet's live state.
    private func tint(state: PetState, attention: VisualAttention, freshness: Freshness) -> Color {
        if freshness == .authRequired { return pal.authGlyph }
        switch state {
        case .alert: return pal.actionFill
        case .sweating, .dozing: return pal.degradedFill
        case .loading: return pal.authGlyph
        case .sprinting, .working: return attention == .degraded ? pal.degradedFill : pal.healthyFill
        case .celebrating: return pal.healthyFill
        case .sleeping: return pal.textSecondary
        }
    }

    private func tapped() {
        guard vm.motionAllowed else { return }
        celebrating = true
        withAnimation(.spring(response: 0.18, dampingFraction: 0.5)) { hopOffset = -4 }
        Task { @MainActor in
            try? await Task.sleep(for: .milliseconds(180))
            withAnimation(.spring(response: 0.3, dampingFraction: 0.55)) { hopOffset = 0 }
            try? await Task.sleep(for: .milliseconds(420))
            celebrating = false
        }
    }
}
