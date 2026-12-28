use super::*;
use windows_sys::Win32::{
    Security::{Authorization::*, *},
    System::Threading::{GetCurrentProcess, OpenProcessToken},
};

pub const DIRECTORY: u32 = 0x1f01ff;
pub const PRIVATE: u32 = 0x13019f;
pub const EXECUTABLE: u32 = PRIVATE | FILE_EXECUTE;

// Storage is pointer aligned and comfortably holds a TOKEN_USER plus
// SECURITY_MAX_SID_SIZE or a single-ACE ACL. Win32 checks both buffer sizes.
pub(super) struct Security {
    token: Box<[usize; 64]>,
    acl: [usize; 64],
}
impl Security {
    pub fn new() -> io::Result<Self> {
        let mut user = Self {
            token: Box::new([0; 64]),
            acl: [0; 64],
        };
        let mut token = null_mut();
        // SAFETY: output buffers are live for the calls. The token is closed on both paths.
        unsafe {
            ok(OpenProcessToken(
                GetCurrentProcess(),
                TOKEN_QUERY,
                &mut token,
            ))?;
            let result = ok(GetTokenInformation(
                token,
                TokenUser,
                user.token.as_mut_ptr().cast(),
                size_of_val(&*user.token) as u32,
                &mut 0,
            ));
            CloseHandle(token);
            result?;
        }
        Ok(user)
    }
    fn sid(&self) -> PSID {
        // SAFETY: successful TokenUser query above initialized the header.
        // Its SID points inside the stable boxed allocation.
        unsafe { (*self.token.as_ptr().cast::<TOKEN_USER>()).User.Sid }
    }
    pub fn descriptor(&mut self, mask: u32) -> io::Result<SECURITY_DESCRIPTOR> {
        let mut sd = SECURITY_DESCRIPTOR::default();
        let p = (&raw mut sd).cast();
        let acl = self.acl.as_mut_ptr().cast();
        // SAFETY: absolute descriptor borrows this caller-owned SID and ACL for
        // the synchronous create. No pointer escapes the shim.
        unsafe {
            ok(InitializeAcl(
                acl,
                size_of_val(&self.acl) as u32,
                ACL_REVISION,
            ))?;
            ok(AddAccessAllowedAce(acl, ACL_REVISION, mask, self.sid()))?;
            ok(InitializeSecurityDescriptor(p, 1))?;
            ok(SetSecurityDescriptorOwner(p, self.sid(), 0))?;
            ok(SetSecurityDescriptorDacl(p, 1, acl, 0))?;
            ok(SetSecurityDescriptorControl(
                p,
                SE_DACL_PROTECTED,
                SE_DACL_PROTECTED,
            ))?;
        }
        Ok(sd)
    }
}

pub fn permissions(file: &File) -> io::Result<u32> {
    let user = Security::new()?;
    let (mut sd, mut owner, mut acl) = (null_mut(), null_mut(), null_mut());
    // SAFETY: GetSecurityInfo returns the owner and ACL in a single allocation.
    // Inspect only a single plain allow ACE, then release the allocation.
    unsafe {
        let code = GetSecurityInfo(
            handle(file),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut acl,
            null_mut(),
            &mut sd,
        );
        if code != 0 {
            return Err(io::Error::from_raw_os_error(code as i32));
        }
        let mut control = 0;
        let mut ace = null_mut();
        let mut result = Err(refused());
        if !owner.is_null()
            && !acl.is_null()
            && EqualSid(user.sid(), owner) != 0
            && GetSecurityDescriptorControl(sd, &mut control, &mut 0) != 0
            && control & SE_DACL_PROTECTED != 0
            && (*acl).AceCount == 1
            && GetAce(acl, 0, &mut ace) != 0
        {
            let a = ace.cast::<ACCESS_ALLOWED_ACE>();
            if (*a).Header.AceType == 0
                && (*a).Header.AceFlags == 0
                && EqualSid(user.sid(), (&raw mut (*a).SidStart).cast()) != 0
            {
                result = Ok((*a).Mask);
            }
        }
        LocalFree(sd);
        result
    }
}

pub fn set_executable(file: &File) -> io::Result<()> {
    let mut user = Security::new()?;
    let sd = user.descriptor(EXECUTABLE)?;
    // SAFETY: descriptor's ACL storage remains live in user until return.
    let code = unsafe {
        SetSecurityInfo(
            handle(file),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            null_mut(),
            null_mut(),
            sd.Dacl,
            null_mut(),
        )
    };
    if code != 0 {
        return Err(io::Error::from_raw_os_error(code as i32));
    }
    Ok(())
}
