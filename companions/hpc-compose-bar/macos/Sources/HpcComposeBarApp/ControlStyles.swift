import HpcComposeBarCore
import SwiftUI

/// Smallest side of anything that can be clicked.
let minimumClickTarget: CGFloat = 28

extension View {
    /// Makes the whole of a control at least `minimumClickTarget` on each
    /// side clickable, also where nothing is drawn.
    func clickTarget() -> some View {
        frame(minWidth: minimumClickTarget, minHeight: minimumClickTarget)
            .contentShape(Rectangle())
    }

    /// Marks the job the keyboard acts on.
    func selectionRing(_ selected: Bool, cornerRadius: CGFloat) -> some View {
        overlay {
            if selected {
                RoundedRectangle(cornerRadius: cornerRadius, style: .continuous)
                    .strokeBorder(Color.accentColor, lineWidth: 2)
                    .allowsHitTesting(false)
            }
        }
        .accessibilityAddTraits(selected ? .isSelected : [])
    }
}

/// The buttons of the popover: one quiet outline, drawn 24 pt tall and
/// clickable over 28 pt. `tint` colours the button that matters most.
struct CardButtonStyle: ButtonStyle {
    let pal: DesignPalette
    var tint: Color?

    func makeBody(configuration: Configuration) -> some View {
        Label(configuration: configuration, pal: pal, tint: tint)
    }

    private struct Label: View {
        let configuration: Configuration
        let pal: DesignPalette
        let tint: Color?
        @Environment(\.isEnabled) private var isEnabled

        var body: some View {
            configuration.label
                .font(.system(size: DesignTypography.callout, weight: tint == nil ? .medium : .semibold))
                .foregroundStyle(isEnabled ? tint ?? pal.textPrimary : pal.textMuted)
                .lineLimit(1)
                .fixedSize()
                .padding(.horizontal, 9)
                .frame(height: 24)
                .background(RoundedRectangle(cornerRadius: DesignRadii.control, style: .continuous).fill(pal.surfaceCard))
                .overlay(
                    RoundedRectangle(cornerRadius: DesignRadii.control, style: .continuous)
                        .strokeBorder((tint ?? pal.borderControl).opacity(isEnabled ? 0.6 : 0.3), lineWidth: 1)
                )
                .opacity(configuration.isPressed ? 0.6 : 1)
                .clickTarget()
        }
    }
}
