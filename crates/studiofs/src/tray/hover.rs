//! The hover text of the Windows icon. The native one holds only about two volumes.
use super::popup_origin;
use windows::{
    Win32::{
        Foundation::{COLORREF, HWND, LPARAM, LRESULT, POINT, RECT, WPARAM},
        Graphics::Gdi::{
            BeginPaint, COLOR_INFOBK, COLOR_INFOTEXT, CreateFontIndirectW, DRAW_TEXT_FORMAT,
            DT_CALCRECT, DT_NOPREFIX, DeleteObject, DrawTextW, EndPaint, GetDC, GetMonitorInfoW,
            GetSysColor, GetSysColorBrush, HDC, InvalidateRect, MONITOR_DEFAULTTONEAREST,
            MONITORINFO, MonitorFromRect, PAINTSTRUCT, ReleaseDC, SelectObject, SetBkMode,
            SetTextColor, TRANSPARENT,
        },
        System::LibraryLoader::GetModuleHandleW,
        UI::{
            HiDpi::{GetDpiForWindow, SystemParametersInfoForDpi},
            WindowsAndMessaging::{
                CS_DROPSHADOW, CreateWindowExW, DefWindowProcW, DestroyWindow, GetClientRect,
                GetCursorPos, GetWindowTextLengthW, GetWindowTextW, HWND_TOPMOST,
                NONCLIENTMETRICSW, RegisterClassW, SPI_GETNONCLIENTMETRICS, SW_HIDE,
                SWP_NOACTIVATE, SWP_NOSIZE, SWP_SHOWWINDOW, SetWindowPos, SetWindowTextW,
                ShowWindow, USER_DEFAULT_SCREEN_DPI, WM_PAINT, WNDCLASSW, WS_BORDER,
                WS_EX_NOACTIVATE, WS_EX_TOOLWINDOW, WS_EX_TOPMOST, WS_POPUP,
            },
        },
    },
    core::{HSTRING, PCWSTR, Result, w},
};

const CLASS: PCWSTR = w!("studiofs_tray_hover");
const PADDING: i32 = 8;
const GAP: i32 = 8;

/// Belongs to the thread that created it.
pub(super) struct HoverWindow(HWND);

impl HoverWindow {
    pub(super) fn new() -> Result<Self> {
        // SAFETY: plain window creation with static strings. A repeated
        // registration fails without effect.
        unsafe {
            let instance = GetModuleHandleW(None)?.into();
            RegisterClassW(&WNDCLASSW {
                style: CS_DROPSHADOW,
                lpfnWndProc: Some(window_proc),
                hInstance: instance,
                hbrBackground: GetSysColorBrush(COLOR_INFOBK),
                lpszClassName: CLASS,
                ..Default::default()
            });
            CreateWindowExW(
                WS_EX_TOPMOST | WS_EX_TOOLWINDOW | WS_EX_NOACTIVATE,
                CLASS,
                PCWSTR::null(),
                WS_POPUP | WS_BORDER,
                0,
                0,
                0,
                0,
                None,
                None,
                Some(instance),
                None,
            )
            .map(Self)
        }
    }

    /// Shows or updates the text next to the icon, without taking the focus.
    pub(super) fn show(&self, icon: tray_icon::Rect, text: &str) -> Result<()> {
        let icon = rect(icon);
        // SAFETY: the window belongs to this thread and every buffer outlives
        // its call.
        unsafe {
            SetWindowTextW(self.0, &HSTRING::from(text))?;
            let mut monitor = MONITORINFO {
                cbSize: size_of::<MONITORINFO>() as u32,
                ..Default::default()
            };
            GetMonitorInfoW(
                MonitorFromRect(&raw const icon, MONITOR_DEFAULTTONEAREST),
                &raw mut monitor,
            )
            .ok()?;
            let work = monitor.rcWork;
            // On the screen of the icon first, to get the scale of that screen.
            SetWindowPos(
                self.0,
                Some(HWND_TOPMOST),
                work.left,
                work.top,
                0,
                0,
                SWP_NOACTIVATE | SWP_NOSIZE,
            )?;
            let mut area = RECT::default();
            let dc = GetDC(Some(self.0));
            draw(self.0, dc, &mut area, DT_CALCRECT);
            ReleaseDC(Some(self.0), dc);
            // One unit of border on each side.
            let frame = 2 * (scaled(self.0, PADDING) + 1);
            let size = (
                area.right - area.left + frame,
                area.bottom - area.top + frame,
            );
            let (x, y) = popup_origin(
                (icon.left, icon.top, icon.right, icon.bottom),
                (work.left, work.top, work.right, work.bottom),
                size,
                scaled(self.0, GAP),
            );
            SetWindowPos(
                self.0,
                Some(HWND_TOPMOST),
                x,
                y,
                size.0,
                size.1,
                SWP_NOACTIVATE | SWP_SHOWWINDOW,
            )?;
            let _ = InvalidateRect(Some(self.0), None, true);
        }
        Ok(())
    }

    pub(super) fn hide(&self) {
        // SAFETY: the window belongs to this thread.
        let _ = unsafe { ShowWindow(self.0, SW_HIDE) };
    }
}

impl Drop for HoverWindow {
    fn drop(&mut self) {
        // SAFETY: the window belongs to this thread and is not used again.
        let _ = unsafe { DestroyWindow(self.0) };
    }
}

/// The icon library can miss that the pointer left.
pub(super) fn pointer_is_over(icon: tray_icon::Rect) -> bool {
    let icon = rect(icon);
    let mut pointer = POINT::default();
    // SAFETY: `pointer` outlives the call.
    unsafe { GetCursorPos(&raw mut pointer) }.is_ok()
        && (icon.left..icon.right).contains(&pointer.x)
        && (icon.top..icon.bottom).contains(&pointer.y)
}

fn rect(icon: tray_icon::Rect) -> RECT {
    let (left, top) = (icon.position.x as i32, icon.position.y as i32);
    RECT {
        left,
        top,
        right: left + icon.size.width as i32,
        bottom: top + icon.size.height as i32,
    }
}

/// # Safety
/// `window` must be a window of this thread.
unsafe fn scaled(window: HWND, length: i32) -> i32 {
    // SAFETY: guaranteed by the caller.
    let dpi = unsafe { GetDpiForWindow(window) }.max(USER_DEFAULT_SCREEN_DPI);
    length * dpi as i32 / USER_DEFAULT_SCREEN_DPI as i32
}

/// Draws the window text, or only measures it with `DT_CALCRECT`.
///
/// # Safety
/// `window` must be a window of this thread and `dc` its device context.
unsafe fn draw(window: HWND, dc: HDC, area: &mut RECT, format: DRAW_TEXT_FORMAT) {
    // SAFETY: guaranteed by the caller. Every buffer outlives its call, and the
    // font is deleted only after it was deselected.
    unsafe {
        let mut text = vec![0; GetWindowTextLengthW(window) as usize + 1];
        let length = GetWindowTextW(window, &mut text) as usize;
        let mut metrics = NONCLIENTMETRICSW {
            cbSize: size_of::<NONCLIENTMETRICSW>() as u32,
            ..Default::default()
        };
        // On failure the zeroed description selects the system font.
        let _ = SystemParametersInfoForDpi(
            SPI_GETNONCLIENTMETRICS.0,
            metrics.cbSize,
            Some((&raw mut metrics).cast()),
            0,
            GetDpiForWindow(window),
        );
        let font = CreateFontIndirectW(&raw const metrics.lfStatusFont);
        let previous = SelectObject(dc, font.into());
        SetBkMode(dc, TRANSPARENT);
        SetTextColor(dc, COLORREF(GetSysColor(COLOR_INFOTEXT)));
        DrawTextW(dc, &mut text[..length], area, format | DT_NOPREFIX);
        SelectObject(dc, previous);
        let _ = DeleteObject(font.into());
    }
}

unsafe extern "system" fn window_proc(
    window: HWND,
    message: u32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    // SAFETY: Windows calls this on the thread of the window with its arguments.
    unsafe {
        if message != WM_PAINT {
            return DefWindowProcW(window, message, wparam, lparam);
        }
        let mut paint = PAINTSTRUCT::default();
        let dc = BeginPaint(window, &raw mut paint);
        let mut area = RECT::default();
        if GetClientRect(window, &raw mut area).is_ok() {
            let padding = scaled(window, PADDING);
            area.left += padding;
            area.top += padding;
            draw(window, dc, &mut area, DRAW_TEXT_FORMAT(0));
        }
        let _ = EndPaint(window, &raw const paint);
        LRESULT(0)
    }
}
