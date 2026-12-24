pub mod admin;
pub mod basicauth;
pub mod codec;
pub mod config;
pub mod dbx;
pub mod delivery;
pub mod flags;
pub mod gate;
pub mod hmacauth;
pub mod httpclient;
pub mod httpserver;
pub mod instruction;
pub mod kube;
pub mod lease;
pub mod leasefence;
pub mod lifecycle;
pub mod login;
pub mod logx;
pub mod natsx;
pub mod obs;
pub mod problem;
mod protojson;
pub mod timefmt;

pub mod pb {
    include!(concat!(env!("OUT_DIR"), "/jammy.v1.rs"));
}
