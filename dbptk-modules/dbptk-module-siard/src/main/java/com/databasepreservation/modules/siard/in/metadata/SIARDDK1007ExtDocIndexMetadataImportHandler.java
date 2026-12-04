/**
 * The contents of this file are subject to the license and copyright
 * detailed in the LICENSE file at the root of the source
 * tree and available online at
 *
 * https://github.com/keeps/db-preservation-toolkit
 */
package com.databasepreservation.modules.siard.in.metadata;

/**
 *
 * @author Alexandre Flores <aflores@keep.pt>
 */
public class SIARDDK1007ExtDocIndexMetadataImportHandler extends SIARDDKDocIndexMetadataImportHandler {

  @Override
  String getDocLocalName() {
    return "doc";
  }
}
