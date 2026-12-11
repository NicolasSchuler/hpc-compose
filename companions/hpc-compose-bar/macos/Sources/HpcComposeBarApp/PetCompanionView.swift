import AppKit
import HpcComposeBarCore
import SwiftUI

/// The in-popover companion: a 32x26pt button whose pet loops a two-frame
/// pose for its mood (1.2 s cycle) only while the popover is open and neither
/// Reduce Motion nor Low Power Mode is on. Hovering perks it up with a spring
/// tilt and shows the header's speech bubble (`hovering` tells the header);
/// clicking hops and toggles the fleet summary. The pet is drawn for the
/// fleet's freshness like the menu bar icon: an outline once data is only
/// last known, and the outline holding the key while a cluster needs a
/// sign-in, which is never presented as live.
struct PetCompanionButton: View {
    @ObservedObject var vm: BarViewModel
    let pal: DesignPalette
    @Binding var hovering: Bool
    @ViewState private var celebrating = false
    @ViewState private var hopOffset: CGFloat = 0

    var body: some View {
        let hovered = hovering || vm.previewPetHover
        let mood = vm.petMood
        let animate = vm.isPopoverShown && vm.motionAllowed && !hovered && !celebrating
        let glance = FleetGlance(snapshot: vm.snapshot)
        let attention = vm.snapshot?.worstAttention ?? .none
        let freshness = vm.effectiveFreshness
        let tilt = hovered && (vm.motionAllowed || vm.mode == .preview)

        Button(action: tapped) {
            TimelineView(.animation(minimumInterval: 0.6, paused: !animate)) { context in
                let frame = animate ? Int(context.date.timeIntervalSinceReferenceDate / 0.6) : 0
                let pose: PetPose = hovered
                    ? .hoverPerk
                    : (celebrating ? .celebrateHop : mood.frames[frame % mood.frames.count])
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
                .foregroundStyle(tint(mood: mood, attention: attention, freshness: freshness))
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
        .accessibilityLabel("Cluster companion")
        .accessibilityValue(glance.bubble)
        .accessibilityHint("Toggles the fleet summary")
    }

    /// The sign-in blue while a cluster needs a sign-in; otherwise the
    /// colour of the pet's mood.
    private func tint(mood: PetMood, attention: VisualAttention, freshness: Freshness) -> Color {
        if freshness == .authRequired { return pal.authGlyph }
        switch mood {
        case .alert: return pal.actionFill
        case .working: return attention == .degraded ? pal.degradedFill : pal.healthyFill
        case .celebrating: return pal.healthyFill
        case .sleeping: return pal.textSecondary
        }
    }

    private func tapped() {
        let motion = vm.motionAllowed
        withAnimation(motion ? .spring(response: 0.3, dampingFraction: 0.8) : nil) {
            vm.showFleetSummary.toggle()
        }
        guard motion else { return }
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

/// The pet's speech bubble: at most two lines of 11 pt text in a rounded
/// rectangle whose tail points right, at the pet. It is as wide as its text
/// needs, up to `maxWidth` (tail included), and never taller than the header.
struct SpeechBubble: View {
    let text: String
    let maxWidth: CGFloat
    let pal: DesignPalette

    private static let horizontalPadding: CGFloat = 10

    var body: some View {
        // Sized from the text's own single-line width, so a short sentence
        // gets a short bubble and a long one wraps at the available width.
        let font = NSFont.monospacedDigitSystemFont(ofSize: 11, weight: .medium)
        let lineWidth = ceil((text as NSString).size(withAttributes: [.font: font]).width) + 1
        let widest = maxWidth - 2 * Self.horizontalPadding - BubbleShape.tail
        Text(breakingBetweenClauses(text))
            .font(.system(size: 11, weight: .medium))
            .monospacedDigit()
            .foregroundStyle(pal.textPrimary)
            .multilineTextAlignment(.leading)
            .lineLimit(2)
            .truncationMode(.tail)
            .fixedSize(horizontal: false, vertical: true)
            .frame(width: min(widest, lineWidth), alignment: .leading)
            .padding(.leading, Self.horizontalPadding)
            .padding(.trailing, Self.horizontalPadding + BubbleShape.tail)
            .padding(.vertical, 6)
            .background(
                BubbleShape()
                    .fill(pal.surfaceCard)
                    .shadow(color: .black.opacity(0.22), radius: 5, y: 1)
            )
            .overlay(BubbleShape().stroke(pal.borderControl.opacity(0.55), lineWidth: 1))
            .help(text)
    }
}

/// Rounded rectangle with a small tail on its right edge, vertically
/// centred, pointing at the pet.
struct BubbleShape: Shape {
    static let tail: CGFloat = 6

    func path(in rect: CGRect) -> Path {
        let right = rect.maxX - Self.tail
        let halfTail: CGFloat = 4
        // The corners leave a straight piece of the right edge for the tail.
        let radius = max(0, min(9, rect.height / 2 - halfTail - 0.5))
        var path = Path()
        path.move(to: CGPoint(x: rect.minX + radius, y: rect.minY))
        path.addArc(
            tangent1End: CGPoint(x: right, y: rect.minY),
            tangent2End: CGPoint(x: right, y: rect.maxY),
            radius: radius
        )
        path.addLine(to: CGPoint(x: right, y: rect.midY - halfTail))
        path.addLine(to: CGPoint(x: rect.maxX, y: rect.midY))
        path.addLine(to: CGPoint(x: right, y: rect.midY + halfTail))
        path.addArc(
            tangent1End: CGPoint(x: right, y: rect.maxY),
            tangent2End: CGPoint(x: rect.minX, y: rect.maxY),
            radius: radius
        )
        path.addArc(
            tangent1End: CGPoint(x: rect.minX, y: rect.maxY),
            tangent2End: CGPoint(x: rect.minX, y: rect.minY),
            radius: radius
        )
        path.addArc(
            tangent1End: CGPoint(x: rect.minX, y: rect.minY),
            tangent2End: CGPoint(x: right, y: rect.minY),
            radius: radius
        )
        path.closeSubpath()
        return path
    }
}
