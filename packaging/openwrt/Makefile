include $(TOPDIR)/rules.mk

PKG_NAME:=aleks-torrserver
PKG_VERSION:=0.1.0
PKG_RELEASE:=128
PKG_BUILD_DIR:=$(BUILD_DIR)/$(PKG_NAME)

include $(INCLUDE_DIR)/package.mk

define Package/aleks-torrserver
  SECTION:=multimedia
  CATEGORY:=Multimedia
  TITLE:=AlekS TorrServer Rust
  DEPENDS:=+procd
endef

define Package/aleks-torrserver/description
  Experimental torrent streaming server. Requires an external data volume.
endef

define Package/aleks-torrserver/conffiles
/etc/config/aleks-torrserver
endef

define Build/Prepare
	$(INSTALL_DIR) $(PKG_BUILD_DIR)
	$(CP) ./files/aleks-torrserver-bin $(PKG_BUILD_DIR)/aleks-torrserver
endef

define Build/Compile
endef

define Package/aleks-torrserver/install
	$(INSTALL_DIR) $(1)/usr/bin $(1)/etc/init.d $(1)/etc/config
	$(INSTALL_BIN) $(PKG_BUILD_DIR)/aleks-torrserver $(1)/usr/bin/aleks-torrserver
	$(INSTALL_BIN) ./files/aleks-torrserver.init $(1)/etc/init.d/aleks-torrserver
	$(INSTALL_CONF) ./files/aleks-torrserver.config $(1)/etc/config/aleks-torrserver
endef

$(eval $(call BuildPackage,aleks-torrserver))
