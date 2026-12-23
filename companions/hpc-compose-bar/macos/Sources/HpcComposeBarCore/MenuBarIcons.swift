import AppKit
import CoreGraphics

/// Optional 3-frame one-shot blink phase (`nil` = static at rest, 0 timers).
public enum PetBlinkFrame: Sendable, Equatable {
    case squashOld
    case closedNew
    case squashNew
}

/// Expressive pet pose (mirrors `PetPose` in `src/icons.rs`). `rest` is the
/// static menu bar pose; the others drive short, motion-gated animations.
public enum PetPose: String, CaseIterable, Sendable {
    case rest
    /// Left ear twitch + glance left (alternates with `workingB` while busy).
    case workingA = "working-a"
    /// Right ear twitch + glance right.
    case workingB = "working-b"
    /// Tall perked ears and bright eyes on hover.
    case hoverPerk = "hover-perk"
    /// Ears flattened sideways, wide eyes, slight crouch.
    case alertBounce = "alert-bounce"
    /// `^.^` eyes, a 1pt hop, and a ground shadow.
    case celebrateHop = "celebrate-hop"
    /// Peaceful closed eyes, relaxed ears, and a floating `z`.
    case sleepingZ = "sleeping-z"
    /// Weight-lifting barbell held overhead during startup / `model_load` (frame A).
    case loadingA = "loading-a"
    /// Weight-lifting barbell pressed slightly higher during startup / `model_load` (frame B).
    case loadingB = "loading-b"
    /// Forward-leaning ears, bright eyes, and speed ticks under high GPU compute (frame A).
    case sprintingA = "sprinting-a"
    /// Forward-leaning ears, bright eyes, and shifted speed ticks under high GPU compute (frame B).
    case sprintingB = "sprinting-b"
    /// Wide/dot asymmetrical eyes with a brow sweat droplet near power/VRAM/thermal limits.
    case sweating
    /// Half-closed dozing eyes with a side `z` during an idle-GPU watchdog warning.
    case dozing

    /// Left ear tip, right ear tip, vertical body offset, eye glance offset.
    var geometry: (left: CGPoint, right: CGPoint, dy: CGFloat, eyeDx: CGFloat) {
        switch self {
        case .rest: return (CGPoint(x: 1.2, y: 1), CGPoint(x: 16.8, y: 1), 0, 0)
        case .workingA: return (CGPoint(x: 2.8, y: 2.5), CGPoint(x: 16.8, y: 1), 0, -0.5)
        case .workingB: return (CGPoint(x: 1.2, y: 1), CGPoint(x: 15.2, y: 2.5), 0, 0.5)
        case .hoverPerk: return (CGPoint(x: 2.5, y: 0.6), CGPoint(x: 15.5, y: 0.6), 0, 0)
        case .alertBounce: return (CGPoint(x: 0.7, y: 5), CGPoint(x: 17.3, y: 5), 0.5, 0)
        case .celebrateHop: return (CGPoint(x: 1.2, y: 1.6), CGPoint(x: 16.8, y: 1.6), -1, 0)
        case .sleepingZ: return (CGPoint(x: 2, y: 2.5), CGPoint(x: 16, y: 2.5), 0, 0)
        case .loadingA: return (CGPoint(x: 1.8, y: 2.2), CGPoint(x: 16.2, y: 2.2), 1.6, 0)
        case .loadingB: return (CGPoint(x: 1.5, y: 1.8), CGPoint(x: 16.5, y: 1.8), 1.1, 0)
        case .sprintingA: return (CGPoint(x: 0.4, y: 2.2), CGPoint(x: 15.4, y: 1.4), 0.2, 0.9)
        case .sprintingB: return (CGPoint(x: 0.8, y: 1.8), CGPoint(x: 15.8, y: 2.0), -0.3, 1.1)
        case .sweating: return (CGPoint(x: 1.0, y: 3.2), CGPoint(x: 17.0, y: 3.2), 0.4, -0.3)
        case .dozing: return (CGPoint(x: 0.6, y: 3.8), CGPoint(x: 16.4, y: 3.4), 0.6, 0)
        }
    }
}

/// Renders crisp 18x18pt `isTemplate = true` icons for the macOS menu bar:
/// the default GPU chip (frame, pins, `▂▅▇` waveform bars, hollow squares when
/// the data is delayed, a slash when offline, a key when sign-in is required,
/// and a 9pt bottom-right attention badge on a knocked-out ring) or the
/// opt-in Batch the lynx. The eyes and a smaller corner badge show attention,
/// the outline shows freshness, and only a live completion carries a ticket. Geometry mirrors
/// the companion's SVG in `src/icons.rs`.
public enum MenuBarIconRenderer {
    public static let size = NSSize(width: 18, height: 18)

    @MainActor
    public static func render(
        attention: VisualAttention,
        freshness: Freshness,
        pet: Bool,
        blink: PetBlinkFrame? = nil,
        pose: PetPose = .rest
    ) -> NSImage {
        let image = NSImage(size: size, flipped: true) { _ in
            guard let ctx = NSGraphicsContext.current?.cgContext else { return false }
            draw(in: ctx, attention: attention, freshness: freshness, pet: pet, blink: blink, pose: pose)
            return true
        }
        image.isTemplate = true
        image.accessibilityDescription = pet
            ? "hpc-compose Batch the lynx, \(attention.rawValue), \(freshness.rawValue), \(pose.rawValue)"
            : "hpc-compose: \(attention.rawValue), \(freshness.rawValue)"
        return image
    }

    /// Draws one icon into `ctx`, whose user space must be 18x18pt with y
    /// pointing down. Knockouts use `.clear` inside a transparency layer, so
    /// they never punch through whatever is already in `ctx`.
    public static func draw(
        in ctx: CGContext,
        attention: VisualAttention,
        freshness: Freshness,
        pet: Bool,
        blink: PetBlinkFrame? = nil,
        pose: PetPose = .rest
    ) {
        ctx.saveGState()
        ctx.beginTransparencyLayer(auxiliaryInfo: nil)
        let ink = CGColor(gray: 0, alpha: 1)
        ctx.setFillColor(ink)
        ctx.setStrokeColor(ink)
        if pet {
            drawPet(ctx, attention: attention, freshness: freshness, blink: blink, pose: pose)
        } else {
            drawChip(ctx, attention: attention, freshness: freshness)
        }
        ctx.endTransparencyLayer()
        ctx.restoreGState()
    }

    // MARK: GPU chip

    private static let pins: [CGPoint] = [
        CGPoint(x: 5, y: 0), CGPoint(x: 11, y: 0), CGPoint(x: 5, y: 16), CGPoint(x: 11, y: 16),
        CGPoint(x: 0, y: 5), CGPoint(x: 0, y: 11), CGPoint(x: 16, y: 5), CGPoint(x: 16, y: 11),
    ]

    private static func drawChip(_ ctx: CGContext, attention: VisualAttention, freshness: Freshness) {
        let hollow = freshness.isHollow
        ctx.setLineWidth(1)
        ctx.addPath(CGPath(
            roundedRect: CGRect(x: 1.5, y: 1.5, width: 14, height: 14),
            cornerWidth: 3,
            cornerHeight: 3,
            transform: nil
        ))
        ctx.strokePath()
        if !hollow {
            for pin in pins {
                ctx.fill(CGRect(origin: pin, size: CGSize(width: 1, height: 1)))
            }
        }
        switch freshness {
        case .live:
            // Telemetry waveform `▂▅▇` rising from the y = 13 baseline.
            ctx.fill(CGRect(x: 3, y: 10, width: 3, height: 3))
            ctx.fill(CGRect(x: 7, y: 7, width: 3, height: 6))
            ctx.fill(CGRect(x: 11, y: 4, width: 3, height: 9))
        case .stale:
            // Signal unknown: three hollow squares across the upper chip,
            // where the badge never covers them.
            let squares = CGMutablePath()
            for x in [3.0, 7.0, 11.0] {
                squares.addRect(CGRect(x: x, y: 5, width: 3, height: 3))
                squares.addRect(CGRect(x: x + 1, y: 6, width: 1, height: 1))
            }
            ctx.addPath(squares)
            ctx.fillPath(using: .evenOdd)
        case .offline:
            // No signal: the empty chip is struck through from its top-right
            // to its bottom-left corner on a cleared 1pt margin. This
            // diagonal stays clear of the badge.
            ctx.saveGState()
            ctx.setLineCap(.round)
            for (blend, width) in [(CGBlendMode.clear, 3.2), (CGBlendMode.normal, 1.2)] {
                ctx.setBlendMode(blend)
                ctx.setLineWidth(width)
                ctx.move(to: CGPoint(x: 16, y: 1))
                ctx.addLine(to: CGPoint(x: 1, y: 16))
                ctx.strokePath()
            }
            ctx.restoreGState()
        case .authRequired:
            // Key across the upper chip: bow ring right (r = 2.5 around
            // (11, 6), which the badge's cleared ring just misses), shaft
            // with two teeth left.
            let bow = CGMutablePath()
            bow.addEllipse(in: CGRect(x: 8.5, y: 3.5, width: 5, height: 5))
            bow.addEllipse(in: CGRect(x: 10, y: 5, width: 2, height: 2))
            ctx.addPath(bow)
            ctx.fillPath(using: .evenOdd)
            ctx.fill(CGRect(x: 3, y: 5, width: 6, height: 2))
            ctx.fill(CGRect(x: 4, y: 7, width: 1, height: 2))
            ctx.fill(CGRect(x: 6, y: 7, width: 1, height: 2))
        }
        guard attention != .none else { return }
        // Clear a uniform 1pt ring around the badge (r = 5.5 around 13.5, 13.5).
        ctx.setBlendMode(.clear)
        ctx.fillEllipse(in: CGRect(x: 8, y: 8, width: 11, height: 11))
        ctx.setBlendMode(.normal)
        drawBadge(ctx, attention: attention, hollow: hollow)
    }

    /// The attention badge, inscribed in the 9pt disc around `(13.5, 13.5)`.
    /// Observed live it is a solid glyph: `●`, `◐` (left half solid, right
    /// half an open ring), `▲`, `✗`, `✓`. A last-known state (`hollow`) is
    /// drawn as an outline instead: a 1.2pt ring that is empty (healthy) or
    /// holds a centre dot (progressing) or a `✓` (completed), an outlined
    /// triangle (`▲` degraded), and a ring holding a `✗` (action required),
    /// so every state keeps its shape as the data ages.
    private static func drawBadge(_ ctx: CGContext, attention: VisualAttention, hollow: Bool) {
        let centre = CGPoint(x: 13.5, y: 13.5)
        let disc = CGRect(x: 9, y: 9, width: 9, height: 9)
        let ringInnerRadius: CGFloat = 3.3
        func fillRing() {
            let p = CGMutablePath()
            p.addEllipse(in: disc)
            p.addEllipse(in: disc.insetBy(dx: 4.5 - ringInnerRadius, dy: 4.5 - ringInnerRadius))
            ctx.addPath(p)
            ctx.fillPath(using: .evenOdd)
        }
        func strokeCross(reach: CGFloat, width: CGFloat, cap: CGLineCap) {
            ctx.setLineWidth(width)
            ctx.setLineCap(cap)
            ctx.move(to: CGPoint(x: centre.x - reach, y: centre.y - reach))
            ctx.addLine(to: CGPoint(x: centre.x + reach, y: centre.y + reach))
            ctx.move(to: CGPoint(x: centre.x + reach, y: centre.y - reach))
            ctx.addLine(to: CGPoint(x: centre.x - reach, y: centre.y + reach))
            ctx.strokePath()
        }
        func strokeCheck(_ points: [CGPoint], width: CGFloat, cap: CGLineCap) {
            ctx.setLineWidth(width)
            ctx.setLineCap(cap)
            ctx.setLineJoin(.round)
            ctx.addLines(between: points)
            ctx.strokePath()
        }
        ctx.saveGState()
        defer { ctx.restoreGState() }
        switch (attention, hollow) {
        case (.none, _):
            break
        case (.healthy, false):
            ctx.fillEllipse(in: disc)
        case (.progressing, false):
            let p = CGMutablePath()
            p.addEllipse(in: disc)
            p.move(to: CGPoint(x: centre.x, y: centre.y - ringInnerRadius))
            p.addArc(
                center: centre,
                radius: ringInnerRadius,
                startAngle: -.pi / 2,
                endAngle: .pi / 2,
                clockwise: false
            )
            p.closeSubpath()
            ctx.addPath(p)
            ctx.fillPath(using: .evenOdd)
        case (.healthy, true):
            fillRing()
        case (.progressing, true):
            fillRing()
            ctx.fillEllipse(in: CGRect(x: centre.x - 1.3, y: centre.y - 1.3, width: 2.6, height: 2.6))
        case (.degraded, _):
            let p = CGMutablePath()
            p.addLines(between: [
                CGPoint(x: 13.5, y: 9.4), CGPoint(x: 17.9, y: 17), CGPoint(x: 9.1, y: 17),
            ])
            p.closeSubpath()
            if hollow {
                // The same triangle, inset by the ring width.
                p.addLines(between: [
                    CGPoint(x: 13.5, y: 11.8), CGPoint(x: 15.81, y: 15.8), CGPoint(x: 11.19, y: 15.8),
                ])
                p.closeSubpath()
            }
            ctx.addPath(p)
            ctx.fillPath(using: .evenOdd)
        case (.actionRequired, false):
            strokeCross(reach: 2.3, width: 2.2, cap: .round)
        case (.actionRequired, true):
            // `ACTION_REQUIRED_HOLLOW_SVG` in `src/icons.rs`.
            fillRing()
            strokeCross(reach: 1.55, width: 1.4, cap: .butt)
        case (.completed, false):
            strokeCheck(
                [CGPoint(x: 11.05, y: 13.75), CGPoint(x: 12.85, y: 15.55), CGPoint(x: 16.05, y: 11.45)],
                width: 2.2,
                cap: .round
            )
        case (.completed, true):
            fillRing()
            strokeCheck(
                [CGPoint(x: 11.6, y: 13.4), CGPoint(x: 12.9, y: 14.8), CGPoint(x: 15.3, y: 12)],
                width: 1.5,
                cap: .butt
            )
        }
    }

    // MARK: Batch the lynx

    /// The chip's badge at 7/9 of its size in the lower right corner (a 7pt
    /// disc around `(14.5, 14.5)`), under the right eye. The key, the offline
    /// slash, and the ticket each take that corner for themselves.
    private static func drawPetBadge(_ ctx: CGContext, attention: VisualAttention, freshness: Freshness) {
        guard petCarriesBadge(attention: attention, freshness: freshness) else { return }
        ctx.saveGState()
        defer { ctx.restoreGState() }
        ctx.translateBy(x: 4, y: 4)
        ctx.scaleBy(x: 7.0 / 9.0, y: 7.0 / 9.0)
        ctx.setBlendMode(.clear)
        ctx.fillEllipse(in: CGRect(x: 8, y: 8, width: 11, height: 11))
        ctx.setBlendMode(.normal)
        drawBadge(ctx, attention: attention, hollow: freshness.isHollow)
    }

    private static func petCarriesBadge(attention: VisualAttention, freshness: Freshness) -> Bool {
        switch freshness {
        case .live: return attention != .none && attention != .completed
        case .stale: return attention != .none
        case .offline, .authRequired: return false
        }
    }

    /// Two punched lines stay legible in the six points available at 1x.
    private static func drawTicket(_ ctx: CGContext) {
        ctx.saveGState()
        defer { ctx.restoreGState() }
        ctx.translateBy(x: 14.35, y: 14.1)
        ctx.rotate(by: .pi / 9)
        ctx.setBlendMode(.clear)
        ctx.addPath(CGPath(
            roundedRect: CGRect(x: -3.8, y: -3.1, width: 7.6, height: 6.2),
            cornerWidth: 1, cornerHeight: 1, transform: nil
        ))
        ctx.fillPath()
        ctx.setBlendMode(.normal)
        let ticket = CGMutablePath()
        ticket.move(to: CGPoint(x: -3, y: -2.25))
        ticket.addLine(to: CGPoint(x: 3, y: -2.25))
        ticket.addLine(to: CGPoint(x: 3, y: -0.8))
        ticket.addQuadCurve(to: CGPoint(x: 3, y: 0.8), control: CGPoint(x: 1.5, y: 0))
        ticket.addLine(to: CGPoint(x: 3, y: 2.25))
        ticket.addLine(to: CGPoint(x: -3, y: 2.25))
        ticket.addLine(to: CGPoint(x: -3, y: 0.8))
        ticket.addQuadCurve(to: CGPoint(x: -3, y: -0.8), control: CGPoint(x: -1.5, y: 0))
        ticket.closeSubpath()
        ticket.addRect(CGRect(x: -1.5, y: -1.4, width: 3, height: 1))
        ticket.addRect(CGRect(x: -1.5, y: 0.4, width: 2.1, height: 1))
        ctx.addPath(ticket)
        ctx.fillPath(using: .evenOdd)
    }

    private enum Eye {
        case closed, caret, sleepy, dot, wide, bright
    }

    private static func drawPet(
        _ ctx: CGContext,
        attention: VisualAttention,
        freshness: Freshness,
        blink: PetBlinkFrame?,
        pose: PetPose
    ) {
        let g = pose.geometry
        let hollow = freshness.isHollow
        let auth = freshness == .authRequired
        let body = CGMutablePath()
        body.addLines(between: [
            CGPoint(x: 0.7, y: 10.6), CGPoint(x: 2, y: 6), g.left,
            CGPoint(x: 7, y: 4), CGPoint(x: 11, y: 4), g.right,
            CGPoint(x: 16, y: 6), CGPoint(x: 17.3, y: 10.6),
        ])
        // The key replaces the chin. The offline slash replaces one cheek.
        if !auth {
            if freshness == .offline {
                body.move(to: CGPoint(x: 11.3, y: 15.3))
            } else {
                body.addLine(to: CGPoint(x: 15.6, y: 10.6))
                body.addLine(to: CGPoint(x: 17.3, y: 14))
                body.addLine(to: CGPoint(x: 13.9, y: 13.2))
                body.addLine(to: CGPoint(x: 14.5, y: 16))
                body.addLine(to: CGPoint(x: 11.3, y: 15.3))
            }
            body.addLine(to: CGPoint(x: 9, y: 16.8))
            body.addLine(to: CGPoint(x: 6.7, y: 15.3))
            body.addLine(to: CGPoint(x: 3.5, y: 16))
            body.addLine(to: CGPoint(x: 4.1, y: 13.2))
            body.addLine(to: CGPoint(x: 0.7, y: 14))
            body.addLine(to: CGPoint(x: 2.4, y: 10.6))
            body.addLine(to: CGPoint(x: 0.7, y: 10.6))
        }
        let eyes: (Eye, Eye) = {
            if blink == .closedNew { return (.closed, .closed) }
            switch pose {
            case .hoverPerk where attention == .healthy: return (.bright, .bright)
            case .alertBounce: return (.wide, .wide)
            case .celebrateHop where attention != .actionRequired: return (.caret, .caret)
            case .sleepingZ: return (.sleepy, .sleepy)
            case .loadingA, .loadingB: return (.dot, .closed)
            case .sprintingA, .sprintingB: return (.bright, .bright)
            case .sweating: return (.wide, .dot)
            case .dozing: return (.sleepy, .closed)
            case .rest, .workingA, .workingB, .hoverPerk, .celebrateHop:
                switch attention {
                case .none: return (.closed, .closed)
                case .progressing: return (.dot, .closed)
                case .healthy: return (.dot, .dot)
                case .degraded: return (.wide, .dot)
                case .actionRequired: return (.wide, .wide)
                case .completed: return (.caret, .caret)
                }
            }
        }()
        let squashed = blink == .squashOld || blink == .squashNew
        let ey: CGFloat = 8

        // In the solid silhouette eyes are cut out (`.clear`); in the hollow
        // outline they are drawn in ink. `bright` re-adds a sparkle in ink.
        func drawEye(cx: CGFloat, _ eye: Eye) {
            ctx.saveGState()
            defer { ctx.restoreGState() }
            switch eye {
            case .closed:
                ctx.fill(CGRect(x: cx - 2, y: ey - 0.5, width: 4, height: 1.5))
            case .caret:
                ctx.setLineWidth(1.5)
                ctx.setLineCap(.round)
                ctx.move(to: CGPoint(x: cx - 1.75, y: ey + 1))
                ctx.addLine(to: CGPoint(x: cx, y: ey - 1.5))
                ctx.addLine(to: CGPoint(x: cx + 1.75, y: ey + 1))
                ctx.strokePath()
            case .sleepy:
                ctx.setLineWidth(1.3)
                ctx.setLineCap(.round)
                ctx.move(to: CGPoint(x: cx - 1.8, y: ey - 0.4))
                ctx.addQuadCurve(to: CGPoint(x: cx + 1.8, y: ey - 0.4), control: CGPoint(x: cx, y: ey + 1.4))
                ctx.strokePath()
            case .dot where squashed:
                ctx.fillEllipse(in: CGRect(x: cx - 1.5, y: ey - 0.75, width: 3, height: 1.5))
            case .wide where squashed, .bright where squashed:
                ctx.fillEllipse(in: CGRect(x: cx - 2.25, y: ey - 1.12, width: 4.5, height: 2.24))
            case .dot:
                ctx.fillEllipse(in: CGRect(x: cx - 1.5, y: ey - 1.5, width: 3, height: 3))
            case .bright where hollow:
                ctx.fillEllipse(in: CGRect(x: cx - 1.85, y: ey - 1.85, width: 3.7, height: 3.7))
            case .wide where hollow:
                ctx.setLineWidth(1.1)
                ctx.strokeEllipse(in: CGRect(x: cx - 1.8, y: ey - 1.8, width: 3.6, height: 3.6))
            case .wide:
                ctx.fillEllipse(in: CGRect(x: cx - 2.25, y: ey - 2.25, width: 4.5, height: 4.5))
            case .bright:
                ctx.fillEllipse(in: CGRect(x: cx - 2.4, y: ey - 2.4, width: 4.8, height: 4.8))
                ctx.setBlendMode(.normal)
                ctx.fillEllipse(in: CGRect(x: cx + 0.75 - 0.65, y: ey - 0.75 - 0.65, width: 1.3, height: 1.3))
            }
        }

        ctx.saveGState()
        ctx.translateBy(x: 0, y: g.dy)
        ctx.setLineJoin(.round)
        ctx.setLineCap(.round)
        ctx.addPath(body)
        if hollow {
            ctx.setLineWidth(1.2)
            ctx.strokePath()
        } else {
            ctx.fillPath()
            ctx.setBlendMode(.clear)
            if g.left.y < 2.5 {
                ctx.addLines(between: [CGPoint(x: 3.3, y: 3.3), CGPoint(x: 5.7, y: 4.9), CGPoint(x: 3.4, y: 5.6)])
                ctx.fillPath()
            }
            if g.right.y < 2.5 {
                ctx.addLines(between: [CGPoint(x: 14.7, y: 3.3), CGPoint(x: 12.3, y: 4.9), CGPoint(x: 14.6, y: 5.6)])
                ctx.fillPath()
            }
        }
        drawEye(cx: 5.5 + g.eyeDx, eyes.0)
        drawEye(cx: 12.5 + g.eyeDx, eyes.1)
        // The cross stays on the face only where no badge says it.
        if attention == .actionRequired && !auth && !petCarriesBadge(attention: attention, freshness: freshness) {
            ctx.setLineWidth(1.4)
            ctx.move(to: CGPoint(x: 7.65, y: 11))
            ctx.addLine(to: CGPoint(x: 10.35, y: 13.7))
            ctx.move(to: CGPoint(x: 10.35, y: 11))
            ctx.addLine(to: CGPoint(x: 7.65, y: 13.7))
            ctx.strokePath()
        } else {
            ctx.addLines(between: [
                CGPoint(x: 7.3, y: 11.4), CGPoint(x: 9, y: 10.25),
                CGPoint(x: 10.7, y: 11.4), CGPoint(x: 9, y: 12.7),
            ])
            ctx.fillPath()
        }
        ctx.setBlendMode(.normal)
        switch freshness {
        case .offline:
            ctx.setLineWidth(1.4)
            ctx.move(to: CGPoint(x: 12, y: 16.8))
            ctx.addLine(to: CGPoint(x: 17, y: 11.8))
            ctx.strokePath()
        case .authRequired:
            let bow = CGMutablePath()
            bow.addEllipse(in: CGRect(x: 1, y: 12, width: 5, height: 5))
            bow.addEllipse(in: CGRect(x: 2.5, y: 13.5, width: 2, height: 2))
            ctx.addPath(bow)
            ctx.fillPath(using: .evenOdd)
            ctx.fill(CGRect(x: 5.5, y: 13.5, width: 10.5, height: 2))
            ctx.fill(CGRect(x: 10.5, y: 15.5, width: 1.5, height: 1.5))
            ctx.fill(CGRect(x: 14.5, y: 15.5, width: 1.5, height: 1.5))
        case .live where attention == .completed:
            drawTicket(ctx)
        case .live, .stale:
            break
        }
        ctx.restoreGState()

        switch pose {
        case .sleepingZ:
            ctx.saveGState()
            ctx.setLineWidth(0.9)
            ctx.setLineCap(.round)
            ctx.setLineJoin(.round)
            ctx.addLines(between: [
                CGPoint(x: 7.6, y: 0.6), CGPoint(x: 10.2, y: 0.6), CGPoint(x: 7.6, y: 3), CGPoint(x: 10.4, y: 3),
            ])
            ctx.strokePath()
            ctx.restoreGState()
        case .celebrateHop:
            ctx.addPath(CGPath(
                roundedRect: CGRect(x: 6, y: 17.1, width: 6, height: 0.8),
                cornerWidth: 0.4,
                cornerHeight: 0.4,
                transform: nil
            ))
            ctx.fillPath()
        case .loadingA:
            ctx.addPath(CGPath(
                roundedRect: CGRect(x: 3.0, y: 1.1, width: 12.0, height: 0.9),
                cornerWidth: 0.45, cornerHeight: 0.45, transform: nil
            ))
            ctx.addPath(CGPath(
                roundedRect: CGRect(x: 2.6, y: 0.4, width: 1.5, height: 2.3),
                cornerWidth: 0.5, cornerHeight: 0.5, transform: nil
            ))
            ctx.addPath(CGPath(
                roundedRect: CGRect(x: 13.9, y: 0.4, width: 1.5, height: 2.3),
                cornerWidth: 0.5, cornerHeight: 0.5, transform: nil
            ))
            ctx.fillPath()
        case .loadingB:
            ctx.addPath(CGPath(
                roundedRect: CGRect(x: 3.0, y: 0.6, width: 12.0, height: 0.9),
                cornerWidth: 0.45, cornerHeight: 0.45, transform: nil
            ))
            ctx.addPath(CGPath(
                roundedRect: CGRect(x: 2.6, y: 0.0, width: 1.5, height: 2.1),
                cornerWidth: 0.5, cornerHeight: 0.5, transform: nil
            ))
            ctx.addPath(CGPath(
                roundedRect: CGRect(x: 13.9, y: 0.0, width: 1.5, height: 2.1),
                cornerWidth: 0.5, cornerHeight: 0.5, transform: nil
            ))
            ctx.fillPath()
        case .sprintingA:
            ctx.saveGState()
            ctx.setLineWidth(0.9)
            ctx.setLineCap(.round)
            ctx.move(to: CGPoint(x: 0.3, y: 3.0))
            ctx.addLine(to: CGPoint(x: 2.3, y: 3.0))
            ctx.move(to: CGPoint(x: 0.3, y: 5.2))
            ctx.addLine(to: CGPoint(x: 1.9, y: 5.2))
            ctx.strokePath()
            ctx.restoreGState()
        case .sprintingB:
            ctx.saveGState()
            ctx.setLineWidth(0.9)
            ctx.setLineCap(.round)
            ctx.move(to: CGPoint(x: 0.3, y: 2.3))
            ctx.addLine(to: CGPoint(x: 2.4, y: 2.3))
            ctx.move(to: CGPoint(x: 0.5, y: 4.5))
            ctx.addLine(to: CGPoint(x: 2.1, y: 4.5))
            ctx.strokePath()
            ctx.restoreGState()
        case .sweating:
            let drop = CGMutablePath()
            drop.move(to: CGPoint(x: 16.1, y: 0.5))
            drop.addCurve(
                to: CGPoint(x: 17.5, y: 2.9),
                control1: CGPoint(x: 16.1, y: 0.5),
                control2: CGPoint(x: 17.5, y: 2.1)
            )
            drop.addArc(
                center: CGPoint(x: 16.1, y: 2.9),
                radius: 1.4,
                startAngle: 0,
                endAngle: .pi,
                clockwise: false
            )
            drop.addCurve(
                to: CGPoint(x: 16.1, y: 0.5),
                control1: CGPoint(x: 14.7, y: 2.1),
                control2: CGPoint(x: 16.1, y: 0.5)
            )
            drop.closeSubpath()
            ctx.addPath(drop)
            ctx.fillPath()
        case .dozing:
            ctx.saveGState()
            ctx.setLineWidth(0.9)
            ctx.setLineCap(.round)
            ctx.setLineJoin(.round)
            ctx.addLines(between: [
                CGPoint(x: 13.8, y: 0.8), CGPoint(x: 16.2, y: 0.8),
                CGPoint(x: 13.8, y: 2.9), CGPoint(x: 16.3, y: 2.9),
            ])
            ctx.strokePath()
            ctx.restoreGState()
        default:
            break
        }
        drawPetBadge(ctx, attention: attention, freshness: freshness)
    }
}
